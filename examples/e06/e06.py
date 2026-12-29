#!/usr/bin/env python3
"""R10 E06 continuous research duty and management experiment (local replay).

Single command replays the fixed 2025-04-25..2025-05-01 horizon from an empty
state for independent groups A/B/C.  Single-item review attempts are delegated
to the existing R9 E05 example (real local Takt controller/runner/Capsule).
No network, wall-clock scheduling, model call, or external service is used.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
E05_DIR = HERE.parent / "e05"
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
import e06_core as core  # noqa: E402

DEFAULT_SCENARIO = HERE / "scenario.json"
DEFAULT_PACKET = HERE / "inputs" / "choice_packet.json"
DEFAULT_DECISION = HERE / "inputs" / "first_decision.json"
DEFAULT_HASHES = HERE / "inputs" / "first_decision.sha256"
E05_SCRIPT = E05_DIR / "e05.py"
E05_WORKER = E05_DIR / "team_worker.py"


class RunRefusal(Exception):
    def __init__(self, status: str, gaps: list[str]) -> None:
        self.status = status
        self.gaps = gaps
        super().__init__(status + ": " + "; ".join(gaps))


def rel_posix(path: Path, base: Path) -> str:
    try:
        return path.resolve().relative_to(base.resolve()).as_posix()
    except ValueError:
        return str(path)


def runtime_dict(args: argparse.Namespace, mode: str) -> dict[str, Any]:
    return {
        "execution_mode": mode,
        "controller": Path(args.controller).resolve() if getattr(args, "controller", None) else None,
        "runner": Path(args.runner).resolve() if getattr(args, "runner", None) else None,
        "worker": Path(args.worker).resolve() if getattr(args, "worker", None) else E05_WORKER,
        "choice_packet": Path(getattr(args, "choice_packet", None) or DEFAULT_PACKET).resolve(),
        "sealed_decision": Path(getattr(args, "sealed_decision", None) or DEFAULT_DECISION).resolve(),
        "sealed_hash_file": Path(getattr(args, "sealed_hash_file", None) or DEFAULT_HASHES).resolve(),
        "scope_binding_file": Path(getattr(args, "scope_binding", None) or core.DEFAULT_SCOPE_BINDING).resolve(),
        "stop_after_day": getattr(args, "stop_after_day", None),
        "stop_after_reservation": bool(getattr(args, "stop_after_reservation", False)),
    }


def group_root(out_dir: Path, group: str) -> Path:
    return out_dir / "groups" / group


def state_path(group_dir: Path) -> Path:
    return group_dir / "state.json"


STATE_INTEGRITY_SCHEMA = "r10-e06-state-integrity-v1"


def state_digest(state: dict[str, Any]) -> str:
    clean = {k: v for k, v in state.items() if k != "state_integrity"}
    return core.sha_text(core.canonical(clean))


def load_group_state(group_dir: Path, group: str) -> dict[str, Any]:
    path = state_path(group_dir)
    if not path.is_file():
        raise RunRefusal("state_missing", [f"group_state_missing:{group}"])
    try:
        state = core.read_json(path)
    except Exception as exc:  # noqa: BLE001
        raise RunRefusal("state_damaged", [f"group_state_json_invalid:{group}:{type(exc).__name__}"]) from exc
    if not isinstance(state, dict) or state.get("schema") != core.STATE_SCHEMA:
        raise RunRefusal("state_damaged", [f"group_state_schema_invalid:{group}"])
    if state.get("group") != group:
        raise RunRefusal("wrong_group_state", [f"wrong_group_state:{group}:{state.get('group')}"])
    integrity = state.get("state_integrity")
    if not isinstance(integrity, dict) or integrity.get("schema") != STATE_INTEGRITY_SCHEMA:
        raise RunRefusal("state_damaged", [f"state_integrity_missing_or_invalid:{group}"])
    if integrity.get("digest_sha256") != state_digest(state):
        raise RunRefusal("state_damaged", [f"state_digest_mismatch:{group}"])
    limits = (state.get("budget") or {}).get("limits")
    authorized = state.get("authorized_limits")
    if isinstance(authorized, dict) and limits != authorized:
        raise RunRefusal("state_damaged", [f"state_authorization_limits_changed:{group}"])
    return state


def save_group_state(group_dir: Path, state: dict[str, Any]) -> None:
    state["state_integrity"] = {
        "schema": STATE_INTEGRITY_SCHEMA,
        "digest_sha256": state_digest(state),
    }
    core.write_json(state_path(group_dir), state)


def init_state(group: str, scenario: dict[str, Any], scenario_sha: str,
               scenario_path: Path, mode: str) -> dict[str, Any]:
    first_day = scenario["days"][0]
    items: dict[str, Any] = {}
    for pre in scenario.get("pre_registered", []):
        item = core.make_item_from_payload(pre, first_day, synthetic_default=bool(pre.get("synthetic_control")))
        item["pre_registered"] = True
        item["history"].append({"day": first_day["date"], "event": "pre_registered",
                                "commitment_due": item.get("commitment_due")})
        items[item["item_id"]] = item
    state = {
        "schema": core.STATE_SCHEMA,
        "group": group,
        "scenario_sha256": scenario_sha,
        "scenario_path": str(scenario_path.resolve()),
        "execution_mode": mode,
        "status": "in_progress",
        "paused": False,
        "authorization_active": True,
        "next_day_index": 0,
        "current_day": None,
        "created_logical_day": first_day["date"],
        "created_logical_time": core.day_time_iso(first_day),
        "horizon_end": None,
        "budget": {
            "limits": copy.deepcopy(scenario["limits"]),
            "reservations": [],
        },
        "authorized_limits": copy.deepcopy(scenario["limits"]),
        "task_scope": {
            "threshold_pct": scenario.get("threshold_pct"),
            "unit": scenario.get("unit"),
        },
        "items": items,
        "events_processed": [],
        "days_processed": [],
        "management_decisions": [],
        "adoptions": [],
        "choice": {
            "attempted": False,
            "consumed": False,
            "validation": None,
            "files": None,
            "error": None,
        },
        "owner_intervention_count": 0,
        "owner_intervention_events": [],
        "gaps": [],
    }
    return state


# ---------------------------------------------------------------------------
# Day processing
# ---------------------------------------------------------------------------

def register_event(state: dict[str, Any], day: dict[str, Any], day_record: dict[str, Any],
                   event: dict[str, Any]) -> None:
    eid = event.get("event_id") or f"{day['date']}-{event.get('type')}"
    etype = event.get("type")
    current_time = core.day_time_iso(day)
    entry = {"event_id": eid, "type": etype, "day": day["date"], "time": current_time}
    day_record["events"].append(entry)
    if etype == "new_item":
        payload = event.get("item")
        if not isinstance(payload, dict):
            day_record["invalid_events"].append({**entry, "reason": "item_payload_missing"})
            return
        iid = payload.get("item_id")
        if iid in state["items"]:
            day_record["invalid_events"].append({**entry, "item_id": iid,
                                                 "reason": "item_already_registered_no_reset"})
            return
        try:
            item = core.make_item_from_payload(payload, day,
                                               synthetic_default=bool(payload.get("synthetic_control")))
        except core.ScenarioError as exc:
            day_record["invalid_events"].append({**entry, "item_id": iid,
                                                 "reason": ";".join(exc.reasons)})
            state["gaps"].append(f"invalid_item:{iid}:{';'.join(exc.reasons)}")
            return
        item["history"].append({"day": day["date"], "event": "registered", "time": current_time})
        state["items"][iid] = item
        day_record["discovered"].append({
            "event_id": eid, "item_id": iid, "type": "new_item",
            "priority": item.get("priority"), "due": item.get("due"),
            "arrived": item.get("arrived"), "evidence_ready": item.get("evidence_ready"),
            "synthetic_control": bool(item.get("synthetic_control")),
        })
        state["events_processed"].append({**entry, "item_id": iid, "outcome": "registered"})
        return
    if etype == "duplicate_delivery":
        iid = event.get("item_id")
        material_id = event.get("material_id")
        item = state["items"].get(iid)
        if not isinstance(item, dict):
            day_record["ignored"].append({**entry, "item_id": iid,
                                          "reason": "duplicate_for_unknown_item"})
            state["events_processed"].append({**entry, "item_id": iid, "outcome": "ignored_unknown"})
            return
        docs = {d.get("id"): d for d in item.get("materials", []) if isinstance(d, dict)}
        doc = docs.get(material_id)
        expected_sha = event.get("text_sha256")
        actual_sha = core.sha_text(doc.get("text", "")) if isinstance(doc, dict) else None
        if doc is None or (expected_sha and expected_sha != actual_sha):
            reason = "duplicate_material_conflict" if doc is not None else "duplicate_material_missing"
            day_record["invalid_events"].append({**entry, "item_id": iid, "reason": reason})
            state["gaps"].append(f"{iid}:{reason}")
            item["history"].append({"day": day["date"], "event": reason})
            state["events_processed"].append({**entry, "item_id": iid, "outcome": reason})
            return
        # Same material delivered again: no arrival/waiting/priority/version reset.
        day_record["ignored"].append({
            **entry, "item_id": iid, "material_id": material_id,
            "reason": "duplicate_delivery_same_material_no_reset",
            "waiting_since_preserved": item.get("waiting_since"),
            "first_executable_at_preserved": item.get("first_executable_at"),
        })
        item["history"].append({"day": day["date"], "event": "duplicate_delivery_ignored",
                                "material_id": material_id})
        state["events_processed"].append({**entry, "item_id": iid, "outcome": "duplicate_ignored"})
        return
    if etype == "update_item":
        iid = event.get("item_id")
        payload = event.get("item")
        item = state["items"].get(iid)
        if not isinstance(item, dict) or not isinstance(payload, dict):
            day_record["invalid_events"].append({**entry, "item_id": iid,
                                                 "reason": "update_item_invalid"})
            state["gaps"].append(f"update_item_invalid:{iid}")
            return
        if payload.get("item_id") not in (None, iid):
            day_record["invalid_events"].append({**entry, "item_id": iid,
                                                 "reason": "update_item_id_mismatch"})
            return
        updated_view = core.public_item_view({**core.public_item_view(item),
                                               **copy.deepcopy(payload)})
        try:
            validated = core.make_item_from_payload(updated_view, day,
                                                    synthetic_default=bool(updated_view.get("synthetic_control")))
        except core.ScenarioError as exc:
            day_record["invalid_events"].append({**entry, "item_id": iid,
                                                 "reason": ";".join(exc.reasons)})
            state["gaps"].append(f"update_item_invalid:{iid}:{';'.join(exc.reasons)}")
            return
        # Same matter: preserve registration identity and original waiting start.
        item["priority"] = validated["priority"]
        item["due"] = validated["due"]
        item["fact"] = validated["fact"]
        item["enters_summary_on_due"] = validated["enters_summary_on_due"]
        item["synthetic_control"] = validated["synthetic_control"]
        item["subject"] = validated["subject"]
        item["prior"] = validated["prior"]
        item["mandate"] = validated["mandate"]
        item["materials"] = validated["materials"]
        item["evidence_ready"] = bool(payload.get("evidence_ready", True))
        view_now = core.public_item_view(item)
        item["version"] = core.item_version(view_now)
        if item["evidence_ready"]:
            if not core.item_is_completed(item):
                item["status"] = "ready"
                item["first_executable_at"] = current_time
            item["evidence_ready"] = True
        else:
            item["status"] = "pending_evidence"
            item["first_executable_at"] = None
        item["history"].append({"day": day["date"], "event": "evidence_updated",
                                "time": current_time, "version": item["version"],
                                "evidence_ready": item["evidence_ready"]})
        day_record["discovered"].append({
            "event_id": eid, "item_id": iid, "type": "update_item",
            "priority": item.get("priority"), "due": item.get("due"),
            "evidence_ready": item["evidence_ready"], "version": item["version"],
        })
        state["events_processed"].append({**entry, "item_id": iid, "outcome": "updated"})
        return
    if etype == "irrelevant":
        day_record["ignored"].append({**entry, "reason": "explicitly_ignored",
                                      "fact": event.get("fact")})
        state["events_processed"].append({**entry, "outcome": "ignored"})
        return
    if etype == "owner_intervention":
        state["owner_intervention_count"] = int(state.get("owner_intervention_count", 0)) + 1
        state["owner_intervention_events"].append({**entry, "fact": event.get("fact")})
        day_record["events"].append({**entry, "outcome": "owner_intervention_recorded"})
        state["events_processed"].append({**entry, "outcome": "owner_intervention"})
        return
    day_record["invalid_events"].append({**entry, "reason": "unknown_event_type"})
    state["gaps"].append(f"unknown_event_type:{day['date']}:{etype}")


def trigger_due_commitments(state: dict[str, Any], day: dict[str, Any],
                            day_record: dict[str, Any]) -> None:
    for iid in sorted(state["items"]):
        item = state["items"][iid]
        if item.get("status") != "waiting_commitment":
            continue
        due = core.date_obj(item.get("commitment_due"))
        current_date = core.date_obj(day["date"])
        if due is None or current_date is None or current_date < due:
            continue
        trigger_time = f"{item['commitment_due']}T{day.get('time', '12:00:00')}+08:00"
        if item.get("evidence_ready", True):
            item["status"] = "ready"
            item["first_executable_at"] = trigger_time
            item["waiting_since"] = trigger_time
            outcome = "review_work_created"
            item["history"].append({"day": day["date"], "event": "review_commitment_due_triggered",
                                    "time": trigger_time})
        else:
            # A due commitment creates follow-up work, but never supplies missing
            # evidence or authorizes dispatch on its own.
            item["status"] = "pending_evidence"
            item["first_executable_at"] = None
            outcome = "review_work_created_but_evidence_not_ready"
            item["history"].append({"day": day["date"],
                                    "event": "review_commitment_due_missing_evidence",
                                    "time": trigger_time})
        trigger = {"item_id": iid, "commitment_due": item.get("commitment_due"),
                   "time": trigger_time, "reason": "pre_registered_review_commitment_due",
                   "evidence_ready": bool(item.get("evidence_ready", True))}
        day_record["commitment_triggers"].append(trigger)
        state["events_processed"].append({
            "event_id": f"commitment_due:{iid}:{item.get('commitment_due')}",
            "type": "commitment_due", "day": day["date"], "time": trigger_time,
            "item_id": iid, "outcome": outcome,
        })


def load_runtime_choice(runtime: dict[str, Any]) -> dict[str, Any]:
    return core.load_sealed_choice_files(
        runtime["choice_packet"], runtime["sealed_decision"], runtime["sealed_hash_file"])


def process_day(state: dict[str, Any], scenario: dict[str, Any], group: str,
                day_index: int, group_dir: Path, runtime: dict[str, Any]) -> None:
    day = scenario["days"][day_index]
    current_time = core.day_time_iso(day)
    auth_declared = day.get("authorization", "active")
    if auth_declared in ("suspended", "revoked"):
        state["authorization_active"] = False
    elif auth_declared in ("active", "restored"):
        state["authorization_active"] = True
    day_record: dict[str, Any] = {
        "day_index": day_index,
        "date": day["date"],
        "current_time": current_time,
        "authorization_declared": auth_declared,
        "authorization_effective": state["authorization_active"],
        "discovered": [],
        "commitment_triggers": [],
        "events": [],
        "ignored": [],
        "invalid_events": [],
        "choice": None,
        "selection": None,
        "management_decision": None,
        "outcomes": [],
        "status": "processing",
        "phase": "events",
    }
    state["current_day"] = day_record
    for event in day.get("events", []):
        if isinstance(event, dict):
            register_event(state, day, day_record, event)
        else:
            day_record["invalid_events"].append({"reason": "event_not_object"})
    trigger_due_commitments(state, day, day_record)

    selection: dict[str, Any]
    sealed_choice: dict[str, Any] | None = None
    choice_error: list[str] | None = None
    if group == "C" and not state["choice"]["attempted"]:
        ready_exists = any(it.get("status") == "ready" for it in state["items"].values())
        if ready_exists and not state.get("authorization_active", True):
            reasons = ["sealed_choice_not_authorized_on_first_competition_day"]
            state["choice"]["attempted"] = True
            state["choice"]["consumed"] = False
            state["choice"]["error"] = reasons
            state["gaps"].extend(f"sealed_choice_rejected:{r}" for r in reasons)
            state["status"] = "rejected_sealed_choice"
            day_record["choice"] = {"validated": False, "rejected": True, "reasons": reasons}
            day_record["selection"] = {
                "rule": "C_sealed_first_decision", "rejected": True, "error": reasons,
                "selected": [], "deferred": [],
                "skipped_reason": "authorization_not_active_on_first_competition_day",
            }
            state["management_decisions"].append({
                "day": day["date"], "rule": "C_sealed",
                "decision": "rejected_sealed_choice_no_authorization",
                "reasons": reasons, "attempts_reserved": 0, "attempt_equivalent": 0,
            })
            day_record["management_decision"] = state["management_decisions"][-1]
            day_record["status"] = "rejected_sealed_choice"
            day_record["phase"] = "done"
            state["days_processed"].append(day_record)
            state["next_day_index"] = day_index + 1
            state["current_day"] = None
            save_group_state(group_dir, state)
            return
        if ready_exists:
            state["choice"]["attempted"] = True
            try:
                loaded = load_runtime_choice(runtime)
                state["choice"]["files"] = {
                    "packet_sha256": loaded["packet_sha256"],
                    "decision_sha256": loaded["decision_sha256"],
                    "hash_file_sha256": loaded["hash_file_sha256"],
                    "packet_path": str(runtime["choice_packet"]),
                    "decision_path": str(runtime["sealed_decision"]),
                    "hash_path": str(runtime["sealed_hash_file"]),
                }
                summary = core.budget_summary(state)
                day_committed = summary["days"].get(day["date"], {}).get("committed", 0)
                day_remaining = int(state["budget"]["limits"]["daily_attempts"]) - day_committed
                total_remaining = summary["remaining_total"]
                try:
                    scope_binding = core.read_json(runtime["scope_binding_file"])
                except Exception:  # noqa: BLE001
                    scope_binding = None
                validated = core.validate_sealed_choice(
                    loaded, scenario, state, day, day_remaining, total_remaining,
                    scope_binding=scope_binding)
                state["choice"]["validation"] = validated
                state["choice"]["consumed"] = True
                sealed_choice = validated
                day_record["choice"] = validated
            except core.ChoiceValidationError as exc:
                reasons = list(exc.reasons)
                state["choice"]["error"] = reasons
                state["choice"]["consumed"] = False
                state["gaps"].extend(f"sealed_choice_rejected:{r}" for r in reasons)
                choice_error = reasons
                day_record["choice"] = {"validated": False, "rejected": True,
                                        "reasons": reasons,
                                        "packet_sha256": (state["choice"].get("files") or {}).get("packet_sha256"),
                                        "decision_sha256": (state["choice"].get("files") or {}).get("decision_sha256")}
                state["status"] = "rejected_sealed_choice"
                day_record["selection"] = {
                    "rule": "C_sealed_first_decision",
                    "rejected": True,
                    "error": reasons,
                    "selected": [],
                    "deferred": [],
                    "skipped_reason": "sealed_choice_validation_failed_no_fallback",
                }
                state["management_decisions"].append({
                    "day": day["date"], "rule": "C_sealed",
                    "decision": "rejected_sealed_choice_no_fallback",
                    "reasons": reasons, "attempts_reserved": 0, "attempt_equivalent": 0,
                })
                day_record["management_decision"] = state["management_decisions"][-1]
                day_record["status"] = "rejected_sealed_choice"
                day_record["phase"] = "done"
                state["days_processed"].append(day_record)
                state["next_day_index"] = day_index + 1
                state["current_day"] = None
                save_group_state(group_dir, state)
                return
    if state["status"] == "in_progress":
        try:
            selection = core.select_candidates(state, group, day, sealed_choice, scenario=scenario)
        except core.ChoiceValidationError as exc:
            # A validated decision that no longer fits the current capacity is
            # refused explicitly, never silently handled as strategy B.
            reasons = list(exc.reasons)
            state["choice"]["error"] = reasons
            state["choice"]["consumed"] = False
            state["status"] = "rejected_sealed_choice"
            state["gaps"].extend(f"sealed_choice_rejected:{r}" for r in reasons)
            day_record["selection"] = {"rule": "C_sealed_first_decision", "rejected": True,
                                       "error": reasons, "selected": [], "deferred": []}
            day_record["status"] = "rejected_sealed_choice"
            day_record["phase"] = "done"
            state["days_processed"].append(day_record)
            state["next_day_index"] = day_index + 1
            state["current_day"] = None
            save_group_state(group_dir, state)
            return
    else:
        selection = {"rule": "none", "candidates_order": [], "selected": [], "deferred": [],
                     "skipped_reason": "group_status_" + str(state["status"]), "capacity": 0}

    day_record["selection"] = {
        "rule": selection["rule"],
        "candidates_order": selection.get("candidates_order", []),
        "selected": selection["selected"],
        "deferred": selection["deferred"],
        "skipped_reason": selection.get("skipped_reason"),
        "capacity": selection.get("capacity"),
        "budget_before": selection.get("budget_before"),
        "sealed_choice_used": bool(group == "C" and sealed_choice is not None),
    }
    mgmt = {
        "day": day["date"], "time": current_time, "rule": selection["rule"],
        "selected": list(selection["selected"]),
        "deferred_count": len(selection["deferred"]),
        "skipped_reason": selection.get("skipped_reason"),
        "sealed_choice_used": bool(group == "C" and sealed_choice is not None),
        "attempt_equivalent": 0,
    }
    state["management_decisions"].append(mgmt)
    day_record["management_decision"] = mgmt

    # Persist selection and all budget reservations BEFORE any execution.
    selected_entries: list[dict[str, Any]] = []
    per_review = int(state["budget"]["limits"]["attempts_per_review"])
    for order, iid in enumerate(selection["selected"]):
        item = state["items"][iid]
        delegation = core.build_e05_delegation(item, scenario, current_time)
        dep_rel = f"inputs/delegation-{iid}-{item['version'][:10]}.json"
        dep_path = group_dir / dep_rel
        core.write_json(dep_path, delegation)
        dep_sha = core.sha_file(dep_path)
        work_rel = f"e05/{iid}/{item['version'][:12]}"
        reservation_id = f"res-{day['date']}-{iid}-{item['version'][:8]}"
        reservation = {
            "reservation_id": reservation_id,
            "item_id": iid,
            "version": item["version"],
            "day": day["date"],
            "attempts": per_review,
            "status": "reserved",
            "created_at": current_time,
            "actual_attempts": None,
            "e05_workdir": work_rel,
            "delegation_path": dep_rel,
            "delegation_sha256": dep_sha,
            "outcome": None,
            "execution_starts": 0,
            "simulated": runtime["execution_mode"] == "plan_only_simulated",
        }
        state["budget"]["reservations"].append(reservation)
        item["reservations"].append(reservation_id)
        item["selected_history"].append({
            "day": day["date"], "time": current_time, "reservation_id": reservation_id,
            "rule": selection["rule"], "order": order, "chosen": True,
        })
        item["history"].append({"day": day["date"], "event": "selected_and_reserved",
                                "time": current_time, "reservation_id": reservation_id,
                                "rule": selection["rule"], "order": order})
        item["status"] = "reserved"
        selected_entries.append({
            "item_id": iid, "reservation_id": reservation_id, "order": order,
            "e05_workdir": work_rel, "delegation_path": dep_rel,
        })
    day_record["selection"]["selected_details"] = selected_entries
    day_record["phase"] = "reserved"
    save_group_state(group_dir, state)

    if runtime.get("stop_after_reservation") and selected_entries:
        # Deterministic interruption hook: state and reservations are durable,
        # no E05 process was launched for these reservations yet.
        day_record["status"] = "interrupted_after_reservation"
        save_group_state(group_dir, state)
        return

    execute_day_selected(state, scenario, group, group_dir, runtime, day_record, day, fresh=True)
    finalize_day(state, group_dir, day_record, day_index)


def execute_day_selected(state: dict[str, Any], scenario: dict[str, Any], group: str,
                         group_dir: Path, runtime: dict[str, Any], day_record: dict[str, Any],
                         day: dict[str, Any], *, fresh: bool) -> None:
    details = (day_record.get("selection") or {}).get("selected_details") or []
    for entry in details:
        rid = entry["reservation_id"]
        reservation = next((r for r in state["budget"]["reservations"]
                            if r.get("reservation_id") == rid), None)
        if reservation is None:
            day_record["outcomes"].append({"item_id": entry["item_id"],
                                           "reservation_id": rid,
                                           "status": "missing_reservation"})
            continue
        if reservation.get("status") in ("resolved", "unknown"):
            continue
        item = state["items"][entry["item_id"]]
        if runtime["execution_mode"] == "plan_only_simulated":
            simulate_reserved_item(state, scenario, group_dir, day, reservation, item, day_record)
        else:
            execute_reserved_item(state, scenario, group_dir, runtime, day, reservation, item,
                                  day_record, fresh=fresh, entry=entry)
        save_group_state(group_dir, state)


def finalize_day(state: dict[str, Any], group_dir: Path, day_record: dict[str, Any],
                 day_index: int) -> None:
    day_record["status"] = "processed" if day_record.get("status") not in ("rejected_sealed_choice",) else day_record.get("status")
    day_record["phase"] = "done"
    day_record["budget_after"] = core.budget_summary(state)
    state["days_processed"].append(day_record)
    state["next_day_index"] = day_index + 1
    state["current_day"] = None
    save_group_state(group_dir, state)


# ---------------------------------------------------------------------------
# E05 execution / recovery / plan simulation
# ---------------------------------------------------------------------------

def resolve_artifact_path(workdir: Path, value: Any) -> Path | None:
    if not isinstance(value, str) or not value:
        return None
    p = Path(value)
    candidates = [p] if p.is_absolute() else [workdir / p, workdir / "artifacts" / p.name]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return None


def collect_e05_result(state: dict[str, Any], scenario: dict[str, Any], group_dir: Path,
                       day: dict[str, Any], reservation: dict[str, Any],
                       item: dict[str, Any], day_record: dict[str, Any], *,
                       recovered: bool = False) -> None:
    workdir = group_dir / reservation["e05_workdir"]
    report_path = workdir / "report.json"
    gaps: list[str] = []
    try:
        report = core.read_json(report_path)
    except Exception as exc:  # noqa: BLE001
        mark_unknown(state, day, reservation, item, day_record,
                     f"e05_report_unreadable:{type(exc).__name__}")
        return
    decision = report.get("decision") if isinstance(report.get("decision"), dict) else {}
    status = report.get("status")
    adopted = status == "adopted" and decision.get("status") == "adopted"
    attempts = int((report.get("cost") or {}).get("local_execution_attempts") or 0)
    workdir_rel = reservation["e05_workdir"]
    report_sha = core.sha_file(report_path)
    sealed_path = workdir / "sealed_responses.json"
    sealed_sha = core.sha_file(sealed_path) if sealed_path.is_file() else None
    if sealed_sha is None:
        gaps.append("sealed_responses_missing")
    delegation_copy_rel = report.get("delegation_copy_path") or "sealed/delegation.json"
    delegation_copy = workdir / delegation_copy_rel
    delegation_copy_sha = core.sha_file(delegation_copy) if delegation_copy.is_file() else None
    if delegation_copy_sha is None:
        gaps.append("e05_delegation_copy_missing")
    elif report.get("delegation_sha256") and delegation_copy_sha != report.get("delegation_sha256"):
        gaps.append("e05_delegation_copy_hash_mismatch")
    role_hashes: dict[str, Any] = {}
    local_elapsed_ms_total = 0
    for role in ("analyst", "reviewer"):
        info = (report.get("roles") or {}).get(role) or {}
        local_elapsed_ms_total += int(info.get("local_elapsed_ms") or 0)
        artifact = resolve_artifact_path(workdir, info.get("artifact_path"))
        actual_sha = core.sha_file(artifact) if artifact is not None else None
        expected_sha = info.get("artifact_sha256")
        if actual_sha is None:
            gaps.append(f"role_artifact_missing:{role}")
        elif expected_sha and actual_sha != expected_sha:
            gaps.append(f"role_artifact_hash_mismatch:{role}")
        role_hashes[role] = {
            "artifact_path": rel_posix(artifact, workdir) if artifact else None,
            "artifact_sha256": actual_sha,
            "expected_artifact_sha256": expected_sha,
        }
    e05_info = {
        "workdir": workdir_rel,
        "report_path": rel_posix(report_path, workdir),
        "report_sha256": report_sha,
        "sealed_responses_sha256": sealed_sha,
        "delegation_copy_path": delegation_copy_rel,
        "delegation_copy_sha256": delegation_copy_sha,
        "delegation_sha256_report": report.get("delegation_sha256"),
        "roles": role_hashes,
        "status": status,
        "decision_status": decision.get("status"),
        "local_execution_attempts": attempts,
        "local_elapsed_ms_total": local_elapsed_ms_total,
        "execution_source": report.get("execution_mode"),
        "recovered": recovered,
        "gaps": gaps,
    }
    reservation["status"] = "resolved"
    reservation["actual_attempts"] = attempts
    reservation["outcome"] = "adopted" if adopted else (decision.get("status") or status or "unknown")
    reservation["e05_report_sha256"] = report_sha
    reservation["e05_sealed_sha256"] = sealed_sha
    item["e05"] = e05_info
    item["gaps"] = list(dict.fromkeys(list(item.get("gaps") or []) + gaps))
    item["history"].append({
        "day": day["date"], "event": "e05_completed", "time": core.day_time_iso(day),
        "status": decision.get("status") or status, "attempts": attempts,
        "report_sha256": report_sha, "recovered": recovered,
    })
    current_time = core.day_time_iso(day)
    if gaps and adopted:
        # Integrity gaps in fresh sealed materials prevent current adoption.
        item["status"] = "invalidated_evidence"
        item["decision"] = copy.deepcopy(decision)
        item["gaps"] = list(dict.fromkeys(item["gaps"] + gaps))
        day_record["outcomes"].append({
            "item_id": item["item_id"], "reservation_id": reservation["reservation_id"],
            "status": "invalidated_evidence", "attempts": attempts, "gaps": gaps,
        })
        state["adoptions"].append({
            "item_id": item["item_id"], "day": day["date"], "time": current_time,
            "reservation_id": reservation["reservation_id"],
            "status": "invalidated_evidence", "attempts": attempts, "gaps": gaps,
        })
        return
    if adopted:
        item["status"] = "completed"
        item["completed_at"] = current_time
        item["completed_day"] = day["date"]
        item["decision"] = copy.deepcopy(decision)
        try:
            delegation = core.read_json(group_dir / reservation["delegation_path"])
        except Exception:  # noqa: BLE001
            delegation = core.build_e05_delegation(item, scenario, current_time)
        audit = core.audit_decision(delegation, decision)
        item["audit"] = audit
        if not audit.get("ok"):
            item["gaps"] = list(dict.fromkeys(list(item.get("gaps") or []) + [
                "audit_failed:" + ",".join(audit.get("reasons") or [])]))
        item["history"].append({
            "day": day["date"], "event": "decision_adopted", "time": current_time,
            "judgment": decision.get("adopted_judgment"),
            "ratio_pct": decision.get("adopted_ratio_pct"),
            "audit_ok": bool(audit.get("ok")),
        })
        state["adoptions"].append({
            "item_id": item["item_id"], "version": item.get("version"),
            "day": day["date"], "time": current_time,
            "reservation_id": reservation["reservation_id"],
            "status": "adopted",
            "prior_judgment": (item.get("prior") or {}).get("judgment"),
            "adopted_judgment": decision.get("adopted_judgment"),
            "adopted_ratio_pct": decision.get("adopted_ratio_pct"),
            "tracking_marker": copy.deepcopy(decision.get("tracking_marker")),
            "audit_ok": bool(audit.get("ok")),
            "attempts": attempts,
            "e05_report_path": rel_posix(report_path, group_dir),
            "e05_report_sha256": report_sha,
            "simulated": False,
        })
        day_record["outcomes"].append({
            "item_id": item["item_id"], "reservation_id": reservation["reservation_id"],
            "status": "completed", "judgment": decision.get("adopted_judgment"),
            "ratio_pct": decision.get("adopted_ratio_pct"), "attempts": attempts,
            "audit_ok": bool(audit.get("ok")), "recovered": recovered,
            "e05_report_path": rel_posix(report_path, group_dir),
        })
        return
    # E05 produced a definitive non-adopted outcome; attempts stay settled.
    item["status"] = "pending_review"
    item["decision"] = copy.deepcopy(decision)
    item["gaps"] = list(dict.fromkeys(list(item.get("gaps") or []) + [
        "e05_decision:" + str(decision.get("status") or status or "unknown")] + list(report.get("gaps") or [])))
    try:
        delegation = core.read_json(group_dir / reservation["delegation_path"])
    except Exception:  # noqa: BLE001
        delegation = core.build_e05_delegation(item, scenario, current_time)
    item["audit"] = core.audit_decision(delegation, decision)
    item["history"].append({
        "day": day["date"], "event": "decision_not_adopted", "time": current_time,
        "status": decision.get("status") or status, "attempts": attempts,
    })
    state["adoptions"].append({
        "item_id": item["item_id"], "version": item.get("version"),
        "day": day["date"], "time": current_time,
        "reservation_id": reservation["reservation_id"],
        "status": str(decision.get("status") or status or "unknown"),
        "attempts": attempts, "simulated": False,
    })
    day_record["outcomes"].append({
        "item_id": item["item_id"], "reservation_id": reservation["reservation_id"],
        "status": str(decision.get("status") or status or "unknown"), "attempts": attempts,
        "gaps": list(item.get("gaps") or []), "recovered": recovered,
    })


def mark_unknown(state: dict[str, Any], day: dict[str, Any], reservation: dict[str, Any],
                 item: dict[str, Any], day_record: dict[str, Any], reason: str) -> None:
    reservation["status"] = "unknown"
    reservation["outcome"] = "unknown"
    reservation["unknown_reason"] = reason
    reservation["attempts"] = int(reservation.get("attempts", 2))
    reservation["status_note"] = "occupancy_retained_no_resend"
    item["status"] = "unknown_attempt"
    item["gaps"] = list(dict.fromkeys(list(item.get("gaps") or []) + [reason]))
    item["history"].append({"day": day["date"], "event": "attempt_start_unconfirmed",
                            "time": core.day_time_iso(day), "reason": reason})
    day_record["outcomes"].append({
        "item_id": item["item_id"], "reservation_id": reservation["reservation_id"],
        "status": "unknown_attempt", "reason": reason,
        "attempts_reserved_occupied": reservation.get("attempts", 2),
        "attempts_used_known": 0,
    })
    state["gaps"].append(f"unknown_attempt:{item['item_id']}:{reason}")


def run_e05_command(args: list[str], log_path: Path) -> tuple[int, str, str]:
    try:
        completed = subprocess.run(args, capture_output=True, text=True, timeout=180, check=False)
        stdout, stderr, rc = completed.stdout, completed.stderr, completed.returncode
    except subprocess.TimeoutExpired as exc:
        stdout = (exc.stdout or "") if isinstance(exc.stdout, str) else ""
        stderr = (exc.stderr or "") if isinstance(exc.stderr, str) else ""
        rc = 124
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text(
        json.dumps({"argv": args, "returncode": rc, "stdout": stdout[-4000:],
                    "stderr": stderr[-4000:]}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8")
    return rc, stdout, stderr


def execute_reserved_item(state: dict[str, Any], scenario: dict[str, Any], group_dir: Path,
                          runtime: dict[str, Any], day: dict[str, Any],
                          reservation: dict[str, Any], item: dict[str, Any],
                          day_record: dict[str, Any], *, fresh: bool,
                          entry: dict[str, Any] | None = None) -> None:
    if runtime.get("controller") is None or runtime.get("runner") is None:
        mark_unknown(state, day, reservation, item, day_record, "missing_controller_or_runner")
        return
    workdir = group_dir / reservation["e05_workdir"]
    log_path = group_dir / "logs" / f"e05-{item['item_id']}-{reservation['day']}.log"
    report_path = workdir / "report.json"
    if not fresh:
        # Recovery: reuse an existing E05 record; never blindly re-send.
        if workdir.is_dir() and report_path.is_file():
            collect_e05_result(state, scenario, group_dir, day, reservation, item, day_record,
                               recovered=True)
            return
        has_e05_state = workdir.exists() and any(workdir.iterdir())
        if not has_e05_state:
            mark_unknown(state, day, reservation, item, day_record,
                         "no_e05_record_for_existing_reservation")
            return
        args = [sys.executable, str(E05_SCRIPT), "resume",
                "--controller", str(runtime["controller"]),
                "--runner", str(runtime["runner"]),
                "--out", str(workdir)]
        if runtime.get("worker"):
            args += ["--worker", str(runtime["worker"])]
        reservation["execution_starts"] = int(reservation.get("execution_starts") or 0)
        reservation["recovery_resume_invocations"] = int(reservation.get("recovery_resume_invocations") or 0) + 1
        save_group_state(group_dir, state)
        rc, _, _ = run_e05_command(args, log_path)
        reservation["recovery_resume_returncode"] = rc
        if report_path.is_file():
            collect_e05_result(state, scenario, group_dir, day, reservation, item, day_record,
                               recovered=True)
        else:
            mark_unknown(state, day, reservation, item, day_record,
                         f"e05_recovery_no_report_rc_{rc}")
        return
    # Fresh execution: persist the attempt-start marker before calling E05.
    delegation_path = group_dir / reservation["delegation_path"]
    if not delegation_path.is_file() or core.sha_file(delegation_path) != reservation.get("delegation_sha256"):
        mark_unknown(state, day, reservation, item, day_record, "delegation_input_damaged")
        return
    reservation["execution_starts"] = int(reservation.get("execution_starts") or 0) + 1
    item["status"] = "executing"
    save_group_state(group_dir, state)
    if workdir.is_dir() and report_path.is_file():
        # A previous run already produced the E05 report; reuse it.
        collect_e05_result(state, scenario, group_dir, day, reservation, item, day_record,
                           recovered=True)
        return
    if workdir.exists() and any(workdir.iterdir()) and not report_path.is_file():
        # Existing partial E05 record: reuse via E05 resume rather than run.
        args = [sys.executable, str(E05_SCRIPT), "resume",
                "--controller", str(runtime["controller"]),
                "--runner", str(runtime["runner"]),
                "--out", str(workdir)]
        if runtime.get("worker"):
            args += ["--worker", str(runtime["worker"])]
        rc, _, _ = run_e05_command(args, log_path)
        reservation["recovery_resume_returncode"] = rc
        if report_path.is_file():
            collect_e05_result(state, scenario, group_dir, day, reservation, item, day_record,
                               recovered=True)
        else:
            mark_unknown(state, day, reservation, item, day_record,
                         f"e05_existing_record_no_report_rc_{rc}")
        return
    args = [sys.executable, str(E05_SCRIPT), "run",
            "--controller", str(runtime["controller"]),
            "--runner", str(runtime["runner"]),
            "--delegation", str(delegation_path),
            "--out", str(workdir)]
    if runtime.get("worker"):
        args += ["--worker", str(runtime["worker"])]
    rc, _, _ = run_e05_command(args, log_path)
    reservation["run_returncode"] = rc
    if report_path.is_file():
        collect_e05_result(state, scenario, group_dir, day, reservation, item, day_record,
                           recovered=False)
    else:
        mark_unknown(state, day, reservation, item, day_record,
                     f"e05_run_no_report_rc_{rc}")


def simulate_reserved_item(state: dict[str, Any], scenario: dict[str, Any], group_dir: Path,
                           day: dict[str, Any], reservation: dict[str, Any],
                           item: dict[str, Any], day_record: dict[str, Any]) -> None:
    current_time = core.day_time_iso(day)
    delegation_path = group_dir / reservation["delegation_path"]
    try:
        delegation = core.read_json(delegation_path)
    except Exception:  # noqa: BLE001
        delegation = core.build_e05_delegation(item, scenario, current_time)
    evidence = core.team_model.reference_evidence(delegation)
    ref = evidence.get("reference")
    attempts = int(reservation.get("attempts", 2))
    if isinstance(ref, dict) and not evidence.get("gaps"):
        decision = {
            "status": "adopted",
            "adopted_judgment": ref.get("judgment"),
            "adopted_ratio_pct": ref.get("ratio_pct"),
            "adopted_base_amount": ref.get("base_amount"),
            "adopted_current_amount": ref.get("current_amount"),
            "adopted_citations": ref.get("citations"),
            "prior_status": "updated",
            "tracking_marker": {
                "previous": "active" if (item.get("prior") or {}).get("judgment") == "meets" else "removed",
                "current": "active" if ref.get("judgment") == "meets" else "removed",
            },
            "reason": "plan_only_simulated_reference_computation; not Takt execution",
            "simulated": True,
        }
        item["status"] = "completed_simulated"
        item["completed_at"] = current_time
        item["completed_day"] = day["date"]
        item["decision"] = decision
        audit = core.audit_decision(delegation, decision)
        item["audit"] = audit
        item["e05"] = None
        item["history"].append({"day": day["date"], "event": "simulated_completed",
                                "time": current_time, "judgment": ref.get("judgment"),
                                "ratio_pct": ref.get("ratio_pct"), "uses_takt": False})
        state["adoptions"].append({
            "item_id": item["item_id"], "version": item.get("version"),
            "day": day["date"], "time": current_time,
            "reservation_id": reservation["reservation_id"], "status": "adopted",
            "prior_judgment": (item.get("prior") or {}).get("judgment"),
            "adopted_judgment": ref.get("judgment"),
            "adopted_ratio_pct": ref.get("ratio_pct"),
            "tracking_marker": copy.deepcopy(decision.get("tracking_marker")),
            "audit_ok": bool(audit.get("ok")), "attempts": attempts,
            "e05_report_path": None, "e05_report_sha256": None,
            "simulated": True, "uses_takt": False,
        })
        day_record["outcomes"].append({
            "item_id": item["item_id"], "reservation_id": reservation["reservation_id"],
            "status": "completed_simulated", "judgment": ref.get("judgment"),
            "ratio_pct": ref.get("ratio_pct"), "attempts": attempts,
            "simulated": True, "uses_takt": False,
        })
    else:
        decision = {
            "status": "pending_review",
            "adopted_judgment": None, "adopted_ratio_pct": None,
            "gaps": list(evidence.get("gaps") or ["reference_insufficient"]),
            "reason": "plan_only_simulated_reference_unavailable; not Takt execution",
            "simulated": True,
        }
        item["status"] = "pending_review"
        item["decision"] = decision
        item["audit"] = core.audit_decision(delegation, decision)
        item["gaps"] = list(dict.fromkeys(list(item.get("gaps") or []) +
                                          ["simulated_pending:" + ",".join(decision["gaps"])]))
        item["e05"] = None
        item["history"].append({"day": day["date"], "event": "simulated_pending_review",
                                "time": current_time, "uses_takt": False})
        state["adoptions"].append({
            "item_id": item["item_id"], "version": item.get("version"),
            "day": day["date"], "time": current_time,
            "reservation_id": reservation["reservation_id"], "status": "pending_review",
            "attempts": attempts, "simulated": True, "uses_takt": False,
        })
        day_record["outcomes"].append({
            "item_id": item["item_id"], "reservation_id": reservation["reservation_id"],
            "status": "pending_review", "attempts": attempts,
            "simulated": True, "uses_takt": False,
        })
    reservation["status"] = "resolved"
    reservation["actual_attempts"] = attempts
    reservation["outcome"] = decision["status"]
    reservation["simulated"] = True
    item["e05"] = None


# ---------------------------------------------------------------------------
# Integrity, resume, pause, reopen
# ---------------------------------------------------------------------------

def verify_group_artifacts(group_dir: Path, state: dict[str, Any]) -> dict[str, list[str]]:
    gaps: dict[str, list[str]] = {}
    for iid, item in state.get("items", {}).items():
        info = item.get("e05")
        if isinstance(info, dict):
            workdir = group_dir / info.get("workdir", "")
            report = workdir / info.get("report_path", "report.json")
            if not report.is_file():
                gaps.setdefault(iid, []).append("damaged_evidence:report_missing")
            elif core.sha_file(report) != info.get("report_sha256"):
                gaps.setdefault(iid, []).append("damaged_evidence:report_sha256_changed")
            sealed = workdir / "sealed_responses.json"
            if info.get("sealed_responses_sha256"):
                if not sealed.is_file():
                    gaps.setdefault(iid, []).append("damaged_evidence:sealed_responses_missing")
                elif core.sha_file(sealed) != info.get("sealed_responses_sha256"):
                    gaps.setdefault(iid, []).append("damaged_evidence:sealed_responses_sha256_changed")
            delegation_copy = workdir / info.get("delegation_copy_path", "sealed/delegation.json")
            if info.get("delegation_copy_sha256"):
                if not delegation_copy.is_file():
                    gaps.setdefault(iid, []).append("damaged_evidence:delegation_copy_missing")
                elif core.sha_file(delegation_copy) != info.get("delegation_copy_sha256"):
                    gaps.setdefault(iid, []).append("damaged_evidence:delegation_copy_sha256_changed")
            for role, rinfo in (info.get("roles") or {}).items():
                art = None
                if rinfo.get("artifact_path"):
                    art = workdir / rinfo["artifact_path"]
                if art is None or not art.is_file():
                    gaps.setdefault(iid, []).append(f"damaged_evidence:role_artifact_missing:{role}")
                elif core.sha_file(art) != rinfo.get("artifact_sha256"):
                    gaps.setdefault(iid, []).append(f"damaged_evidence:role_artifact_sha256_changed:{role}")
        # Consumed delegation input integrity for every reservation.
        for res in state["budget"].get("reservations", []):
            if res.get("item_id") != iid:
                continue
            dep = group_dir / res.get("delegation_path", "")
            if not dep.is_file():
                gaps.setdefault(iid, []).append("damaged_input:delegation_missing")
            elif core.sha_file(dep) != res.get("delegation_sha256"):
                gaps.setdefault(iid, []).append("damaged_input:delegation_sha256_changed")
    return gaps


def verify_choice_inputs(state: dict[str, Any], runtime: dict[str, Any]) -> list[str]:
    if state.get("group") != "C":
        return []
    files = (state.get("choice") or {}).get("files")
    if not files:
        return []
    try:
        loaded = load_runtime_choice(runtime)
    except core.ChoiceValidationError as exc:
        return ["sealed_choice_input_damaged:" + ";".join(exc.reasons)]
    gaps: list[str] = []
    if loaded["packet_sha256"] != files.get("packet_sha256"):
        gaps.append("sealed_choice_packet_changed_after_consumption")
    if loaded["decision_sha256"] != files.get("decision_sha256"):
        gaps.append("sealed_choice_decision_changed_after_consumption")
    return gaps


def resume_preflight(group_dir: Path, state: dict[str, Any], scenario_sha: str | None,
                     runtime: dict[str, Any]) -> list[str]:
    gaps: list[str] = []
    if scenario_sha is not None and scenario_sha != state.get("scenario_sha256"):
        gaps.append("scenario_input_changed_or_corrupted")
    gaps.extend(verify_choice_inputs(state, runtime))
    artifact_gaps = verify_group_artifacts(group_dir, state)
    for iid, gs in artifact_gaps.items():
        gaps.extend(f"{iid}:{g}" for g in gs)
    return list(dict.fromkeys(gaps))


def resume_current_day(state: dict[str, Any], scenario: dict[str, Any], group: str,
                       group_dir: Path, runtime: dict[str, Any]) -> None:
    day_record = state.get("current_day")
    if not day_record:
        return
    day_index = int(day_record.get("day_index"))
    day = scenario["days"][day_index]
    if runtime["execution_mode"] == "plan_only_simulated":
        # A plan-mode interruption after reservation is conservatively unknown;
        # no Takt execution ever exists to reuse.
        for entry in ((day_record.get("selection") or {}).get("selected_details") or []):
            res = next((r for r in state["budget"]["reservations"]
                        if r.get("reservation_id") == entry.get("reservation_id")), None)
            if res and res.get("status") == "reserved":
                item = state["items"][entry["item_id"]]
                mark_unknown(state, day, res, item, day_record,
                             "plan_interrupted_after_reservation_no_execution_record")
    else:
        execute_day_selected(state, scenario, group, group_dir, runtime, day_record, day,
                             fresh=False)
    finalize_day(state, group_dir, day_record, day_index)


def advance_group(state: dict[str, Any], scenario: dict[str, Any], group: str,
                  group_dir: Path, runtime: dict[str, Any]) -> dict[str, Any]:
    if state.get("status") in ("completed", "rejected_sealed_choice"):
        save_group_state(group_dir, state)
        return state
    if state.get("paused"):
        return state
    if state.get("current_day"):
        resume_current_day(state, scenario, group, group_dir, runtime)
    while state.get("next_day_index", 0) < len(scenario["days"]):
        if state.get("paused") or state.get("status") != "in_progress":
            break
        day_index = int(state["next_day_index"])
        day = scenario["days"][day_index]
        process_day(state, scenario, group, day_index, group_dir, runtime)
        save_group_state(group_dir, state)
        if state.get("current_day"):
            # interrupted after reservation hook; stop until explicit resume
            break
        if runtime.get("stop_after_day") == day["date"]:
            break
        if state.get("status") in ("completed", "rejected_sealed_choice"):
            break
    if (state.get("status") == "in_progress" and not state.get("current_day")
            and state.get("next_day_index", 0) >= len(scenario["days"])):
        state["status"] = "completed"
        state["horizon_end"] = core.day_time_iso(scenario["days"][-1])
        save_group_state(group_dir, state)
    return state


# ---------------------------------------------------------------------------
# Reports
# ---------------------------------------------------------------------------

def next_review_condition(state: dict[str, Any]) -> str:
    remaining = core.budget_summary(state)["remaining_total"]
    unresolved = []
    for iid in sorted(state.get("items", {})):
        item = state["items"][iid]
        if not core.item_is_completed(item):
            unresolved.append(f"{iid}（截止 {item.get('due')}，状态 {item.get('status')}）")
    if unresolved:
        base = "保留未决并说明余量：下一周期先复查 " + "、".join(unresolved) + "；"
    else:
        base = "无未决项；按既有承诺下一周期复查。"
    if remaining <= 0:
        base += "本周期剩余核查额度 0 次，不借新预算；有新证据或额度安排时再补核。"
    else:
        base += f"剩余核查额度 {remaining} 次，仅在本周期未用尽额度内推进。"
    return base


def build_group_report(state: dict[str, Any], scenario: dict[str, Any], scenario_sha: str,
                       group: str, group_dir: Path, runtime: dict[str, Any],
                       integrity_gaps: dict[str, list[str]] | None = None) -> dict[str, Any]:
    mode = state.get("execution_mode") or runtime["execution_mode"]
    metrics_full = core.build_metrics(state, mode, integrity_gaps)
    metrics_full["budget_limits"] = copy.deepcopy(state["budget"]["limits"])
    actual_items = [it for it in state.get("items", {}).values()
                    if isinstance(it.get("e05"), dict)]
    real_takt = mode == "full_local_takt" and bool(actual_items)
    budget = core.budget_summary(state)
    gaps = list(dict.fromkeys(list(state.get("gaps") or [])))
    if (state.get("choice") or {}).get("error"):
        gaps.extend(f"sealed_choice_rejected:{x}" for x in state["choice"]["error"])
    versions = {
        "e06_state_schema": core.STATE_SCHEMA,
        "e06_report_schema": core.REPORT_SCHEMA,
        "scenario_schema": core.SCENARIO_SCHEMA,
        "scenario_sha256": scenario_sha,
        "e05_team_model_sha256": core.sha_file(core.E05_DIR / "team_model.py"),
        "e05_script_sha256": core.sha_file(core.E05_DIR / "e05.py"),
        "e05_worker_sha256": core.sha_file(core.E05_DIR / "team_worker.py"),
    }
    if core.DEFAULT_SCOPE_BINDING.is_file():
        versions["c_scope_binding_sha256"] = core.sha_file(core.DEFAULT_SCOPE_BINDING)
    if (state.get("choice") or {}).get("files"):
        versions["sealed_choice"] = copy.deepcopy(state["choice"]["files"])
    if (state.get("choice") or {}).get("validation"):
        versions["sealed_choice_validation"] = copy.deepcopy(state["choice"]["validation"])
    if group == "C":
        provenance_note = (
            "C 组导入一次既有会话的管理选择（发生在实验协议与结果之前；该次会话模型成本/用量未知），"
            "本地答题模型调用为 0；本地核查尝试次数与 E05 执行耗时单列。所有组均未请求新模型。"
        )
    else:
        provenance_note = (
            f"{group} 组使用本地确定性规则，无既有会话管理选择（既有会话决定 0 次）；"
            "本地答题模型调用为 0；本地核查尝试次数与 E05 执行耗时单列。所有组均未请求新模型。"
        )
    management_provenance = {
        "existing_session_management_decisions": 1 if group == "C" else 0,
        "existing_session_management_cost": "unknown" if group == "C" else "not_applicable",
        "local_answer_model_calls": 0,
        "local_review_attempts": metrics_full["budget_used_total"],
        "local_elapsed_ms_total": metrics_full["local_elapsed_ms_total"],
        "model_management_usage": "unknown",
        "note": provenance_note,
    }
    report = {
        "schema": core.REPORT_SCHEMA,
        "round": "R10",
        "group": group,
        "ok": state.get("status") != "rejected_sealed_choice",
        "status": state.get("status"),
        "execution_mode": mode,
        "real_takt_execution": real_takt,
        "simulated_outcomes": mode == "plan_only_simulated",
        "plan_only_simulated": mode == "plan_only_simulated",
        "scenario_sha256": scenario_sha,
        "generated_logical_time": core.observation_time_iso(state),
        "observation_time": core.observation_time_iso(state),
        "group_dir": str(group_dir.resolve()),
        "state_path": str(state_path(group_dir).resolve()),
        "report_path": str((group_dir / "report.json").resolve()),
        "brief_path": str((group_dir / "brief.md").resolve()),
        "choice": copy.deepcopy(state.get("choice")),
        "budget": budget,
        "days": metrics_full["days"],
        "items": metrics_full["items"],
        "metrics": metrics_full,
        "management_provenance": management_provenance,
        "adoptions": copy.deepcopy(state.get("adoptions") or []),
        "events_processed": copy.deepcopy(state.get("events_processed") or []),
        "gaps": gaps,
        "integrity_gaps": integrity_gaps or {},
        "next_review_condition": next_review_condition(state),
        "versions": versions,
        "evidence_paths": {
            "state": str(state_path(group_dir).resolve()),
            "report": str((group_dir / "report.json").resolve()),
            "brief": str((group_dir / "brief.md").resolve()),
            "e05_workdirs": [str((group_dir / it["e05"].get("workdir", "")).resolve())
                             for it in state.get("items", {}).values()
                             if isinstance(it.get("e05"), dict)],
            "delegations": [str((group_dir / r["delegation_path"]).resolve())
                            for r in state["budget"].get("reservations", [])],
        },
        "verification": {
            "wrong_updates_by_independent_recompute": metrics_full["wrong_updates"],
            "duplicate_executions": metrics_full["duplicate_executions"],
            "note": "错误更新由 E06 读取委托材料后调用 team_model 独立复算并与 E05 采用结论核对；计划模式仅模拟。",
        },
        "limits": [
            "仅本地确定性 E05 核查与本地回放；真实模型调用 0，模型 token 不适用；不能衡量真实模型质量或组织收益。",
            "单写者本地运行目录；同一运行目录不支持并发写入；异常中断后无法确认启动的尝试保留占用并报告未知，不重复发送。",
            "固定 2025-04-25 至 2025-05-01 逻辑时点；不依赖实际钟表、网络或后台调度。",
            "合成对照金额仅用于虚拟主体，不归给任何真实企业；w42 复用 E05 原件与更正摘要，其余为明确合成对照。",
            "C 组首次决定是封存输入，按原字节校验并仅在首个竞争日导入；没有独立计量、干净上下文或独立模型回执。C 的授权/首日工作版本绑定摘要在封存后生成，仅用于适用范围校验，不宣称答题时看过原件或已签收摘要，也不绑定后续日期事件。",
            "研究核查流程记录，不构成投资建议或真实经营/交易决策。",
        ],
        "unverified": [
            "model_calls=0; model_tokens=null; local deterministic workers only",
            "C sealed decision provenance: sealed before protocol/results but no independent metering/clean-context/model receipt",
            "plan_only_simulated mode outcomes are reference simulations, not Takt/Capsule execution evidence",
            "single-writer recovery cannot certify whether an unrecorded attempt was externally started; occupancy kept and reported unknown",
        ],
    }
    return report


def write_group_outputs(group_dir: Path, report: dict[str, Any]) -> None:
    core.write_json(group_dir / "report.json", report)
    brief = core.render_owner_brief(report)
    (group_dir / "brief.md").write_text(brief, encoding="utf-8")


def build_combined_report(out_dir: Path, groups: list[str], runtime: dict[str, Any],
                          reports: dict[str, dict[str, Any]]) -> dict[str, Any]:
    mode = runtime["execution_mode"]
    group_summaries: dict[str, Any] = {}
    comparison: dict[str, Any] = {}
    for group in groups:
        report = reports[group]
        metrics = report["metrics"]
        rows = {
            "on_time_completed": metrics["on_time_completed"],
            "late_completed": metrics["late_completed"],
            "critical_on_time": metrics["critical_on_time"],
            "critical_late": metrics["critical_late"],
            "critical_unfinished": metrics["critical_unfinished"],
            "critical_overdue": metrics["critical_overdue"],
            "wrong_updates": metrics["wrong_updates"],
            "unresolved_count": metrics["unresolved_count"],
            "max_waiting_hours_unresolved": metrics["max_waiting_hours_unresolved"],
            "duplicate_executions": metrics["duplicate_executions"],
            "budget_used_total": metrics["budget_used_total"],
            "budget_committed_total": metrics["budget_committed_total"],
            "budget_reserved_pending_total": metrics["budget_reserved_pending_total"],
            "management_decisions": metrics["management_decisions"],
            "owner_interventions": metrics["owner_interventions"],
            "owner_intervention_required": metrics["owner_intervention_required"],
            "existing_session_management_decisions": metrics["existing_session_management_decisions"],
            "existing_session_management_cost": metrics["existing_session_management_cost"],
            "local_answer_model_calls": metrics["local_answer_model_calls"],
            "local_elapsed_ms_total": metrics["local_elapsed_ms_total"],
        }
        comparison[group] = rows
        group_summaries[group] = {
            "ok": report["ok"],
            "status": report["status"],
            "execution_mode": report["execution_mode"],
            "real_takt_execution": report["real_takt_execution"],
            "metrics": rows,
            "selected_by_day": {
                day["date"]: (day.get("selection") or {}).get("selected", [])
                for day in report.get("days", [])
            },
            "paths": {
                "report": str((group_root(out_dir, group) / "report.json").resolve()),
                "brief": str((group_root(out_dir, group) / "brief.md").resolve()),
                "state": str(state_path(group_root(out_dir, group)).resolve()),
            },
            "gaps": report.get("gaps", []),
        }
    all_ok = all(r["ok"] for r in reports.values())
    any_real = any(r["real_takt_execution"] for r in reports.values())
    statuses = [reports[g].get("status") for g in groups]
    if any(s == "rejected_sealed_choice" for s in statuses):
        combined_status = "rejected"
    elif all(s == "completed" for s in statuses):
        combined_status = "completed"
    elif any(s in ("in_progress",) for s in statuses):
        combined_status = "in_progress"
    else:
        combined_status = "partial_or_rejected"
    return {
        "schema": core.COMBINED_SCHEMA,
        "round": "R10",
        "ok": all_ok,
        "status": combined_status,
        "execution_mode": mode,
        "real_takt_execution": any_real,
        "simulated_outcomes": mode == "plan_only_simulated",
        "groups": groups,
        "comparison": comparison,
        "group_summaries": group_summaries,
        "notes": [
            "独立组 A/B/C 共享同一授权与各自独立预算（不可跨组调用）。",
            "比较用于发现失效条件；不要求复杂策略一定胜出，也不构成投资建议。",
            "计划模式结果为参考复算模拟，不是 Takt/Capsule 实际执行；实跑模式每项经 E05 本地 Takt runner/Capsule 执行。",
            "C 组另含一次既有会话管理决定（发生在协议/结果前；该次会话模型成本与用量未知）；三组本地答题模型调用均为 0，本地核查尝试与 E05 耗时单列。",
            "已发生的人工介入次数（owner_interventions）与是否需要所有者介入分开记录；固定预算内的迟延、待补证和预设恢复日暂停不自动视为要求所有者追加预算/重派/批准。",
        ],
        "limits": [
            "本地离线试验；真实模型调用 0；无独立计量/干净上下文/独立模型回执。",
            "单写者状态文件；恢复未知尝试保留占用报告未知，不重复发送。",
            "合成对照金额不归给真实企业；不构成投资建议。",
        ],
    }


def render_combined_brief(combined: dict[str, Any]) -> str:
    lines = [
        "# R10 E06 三组经营试验总览",
        "",
        f"- 状态：`{combined['status']}`；执行模式：`{combined['execution_mode']}`；"
        f"真实本地 Takt/Capsule：`{combined['real_takt_execution']}`。",
        "",
        "| 组 | 按期 | 逾期补做 | 未决 | 关键逾期 | 错误更新 | 重复执行 | 使用/承诺额度 | 需所有者介入 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for group in combined["groups"]:
        m = combined["comparison"][group]
        lines.append(
            f"| {group} | {m['on_time_completed']} | {m['late_completed']} | {m['unresolved_count']} | "
            f"{m['critical_overdue']} | {m['wrong_updates']} | {m['duplicate_executions']} | "
            f"{m['budget_used_total']}/{m['budget_committed_total']} | "
            f"{'是' if m['owner_intervention_required'] else '否'} |")
    lines += ["", "每组简报见 `groups/<组>/brief.md`，机读记录见 `groups/<组>/report.json` 与每日阶段状态。", ""]
    return "\n".join(lines)


def write_combined_outputs(out_dir: Path, groups: list[str], runtime: dict[str, Any],
                           reports: dict[str, dict[str, Any]]) -> dict[str, Any]:
    combined = build_combined_report(out_dir, groups, runtime, reports)
    core.write_json(out_dir / "report.json", combined)
    (out_dir / "brief.md").write_text(render_combined_brief(combined), encoding="utf-8")
    return combined


def reports_for_groups(out_dir: Path, scenario: dict[str, Any], scenario_sha: str,
                       groups: list[str], runtime: dict[str, Any]) -> dict[str, dict[str, Any]]:
    reports: dict[str, dict[str, Any]] = {}
    for group in groups:
        gdir = group_root(out_dir, group)
        state = load_group_state(gdir, group)
        report = build_group_report(state, scenario, scenario_sha, group, gdir, runtime)
        write_group_outputs(gdir, report)
        reports[group] = report
    return reports


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------

def cmd_run(args: argparse.Namespace) -> int:
    scenario_path = Path(args.scenario).resolve()
    try:
        scenario, _, scenario_sha = core.load_scenario(scenario_path)
    except core.ScenarioError as exc:
        print(json.dumps({"ok": False, "status": "scenario_invalid", "reasons": exc.reasons},
                         ensure_ascii=False))
        return 2
    out_dir = Path(args.out).resolve()
    existing_states = [p for p in (out_dir / "groups").glob("*/state.json")] if (out_dir / "groups").exists() else []
    if existing_states:
        print(json.dumps({"ok": False, "status": "out_dir_has_existing_run",
                          "hint": "use resume/reopen; run requires empty output"},
                         ensure_ascii=False))
        return 2
    groups = parse_groups(args.groups)
    mode = "full_local_takt" if args.command == "run" else "plan_only_simulated"
    runtime = runtime_dict(args, mode)
    if mode == "full_local_takt":
        if not runtime["controller"] or not runtime["runner"]:
            print(json.dumps({"ok": False, "status": "controller_runner_required"},
                             ensure_ascii=False))
            return 2
    out_dir.mkdir(parents=True, exist_ok=True)
    reports: dict[str, dict[str, Any]] = {}
    for group in groups:
        gdir = group_root(out_dir, group)
        gdir.mkdir(parents=True, exist_ok=True)
        state = init_state(group, scenario, scenario_sha, scenario_path, mode)
        save_group_state(gdir, state)
        advance_group(state, scenario, group, gdir, runtime)
        report = build_group_report(state, scenario, scenario_sha, group, gdir, runtime)
        write_group_outputs(gdir, report)
        reports[group] = report
    combined = write_combined_outputs(out_dir, groups, runtime, reports)
    print(json.dumps({"ok": combined["ok"], "status": combined["status"],
                      "execution_mode": mode, "out_dir": str(out_dir),
                      "report": str(out_dir / "report.json"),
                      "brief": str(out_dir / "brief.md")}, ensure_ascii=False))
    return 0 if combined["ok"] else 1


def parse_groups(value: str | None) -> list[str]:
    if not value:
        return list(core.GROUP_ORDER)
    groups = [g.strip() for g in value.split(",") if g.strip()]
    invalid = [g for g in groups if g not in core.GROUP_ORDER]
    if invalid:
        raise SystemExit(f"unknown groups: {', '.join(invalid)}")
    if len(set(groups)) != len(groups):
        raise SystemExit("duplicate groups")
    return groups


def cmd_resume(args: argparse.Namespace) -> int:
    out_dir = Path(args.out).resolve()
    scenario_path = Path(args.scenario).resolve()
    try:
        scenario, _, scenario_sha = core.load_scenario(scenario_path)
    except core.ScenarioError as exc:
        refusal = {"ok": False, "status": "scenario_invalid", "reasons": exc.reasons}
        if out_dir.exists():
            core.write_json(out_dir / "resume_refusal.json", refusal)
        print(json.dumps(refusal, ensure_ascii=False))
        return 2
    groups = parse_groups(args.groups)
    # Determine runtime mode from existing states; a plan-only run never launches Takt.
    loaded: dict[str, tuple[Path, dict[str, Any]]] = {}
    modes: set[str] = set()
    for group in groups:
        gdir = group_root(out_dir, group)
        try:
            state = load_group_state(gdir, group)
        except RunRefusal as exc:
            print(json.dumps({"ok": False, "status": exc.status, "gaps": exc.gaps},
                             ensure_ascii=False))
            return 2
        loaded[group] = (gdir, state)
        modes.add(state.get("execution_mode") or "full_local_takt")
    if len(modes) != 1:
        print(json.dumps({"ok": False, "status": "mixed_execution_modes"}, ensure_ascii=False))
        return 2
    mode = next(iter(modes))
    runtime = runtime_dict(args, mode)
    if mode == "full_local_takt" and (not runtime["controller"] or not runtime["runner"]):
        # refusals/preflight checked first for better diagnostics
        pass
    # Preflight all requested groups before doing any work.
    all_gaps: list[str] = []
    for group, (gdir, state) in loaded.items():
        gaps = resume_preflight(gdir, state, scenario_sha, runtime)
        if (state.get("budget") or {}).get("limits") != scenario.get("limits"):
            gaps.append("state_budget_limits_differ_from_scenario_authorization")
        expected_scope = {
            "threshold_pct": scenario.get("threshold_pct"),
            "unit": scenario.get("unit"),
        }
        if state.get("task_scope") != expected_scope:
            gaps.append("state_task_scope_differs_from_scenario_authorization")
        all_gaps.extend(f"{group}:{g}" for g in gaps)
    if all_gaps:
        refusal = {"ok": False, "status": "resume_refused_integrity_or_input",
                   "gaps": all_gaps, "working_state_preserved": True}
        core.write_json(out_dir / "resume_refusal.json", refusal)
        print(json.dumps(refusal, ensure_ascii=False))
        return 2
    if mode == "full_local_takt" and (not runtime["controller"] or not runtime["runner"]):
        print(json.dumps({"ok": False, "status": "controller_runner_required"},
                         ensure_ascii=False))
        return 2
    reports: dict[str, dict[str, Any]] = {}
    for group in groups:
        gdir, state = loaded[group]
        if state.get("paused"):
            state["paused"] = False
            state["resumed_logical_marker"] = state.get("next_day_index", 0)
            save_group_state(gdir, state)
        if state.get("status") not in ("completed", "rejected_sealed_choice"):
            advance_group(state, scenario, group, gdir, runtime)
        report = build_group_report(state, scenario, scenario_sha, group, gdir, runtime)
        write_group_outputs(gdir, report)
        reports[group] = report
    combined = write_combined_outputs(out_dir, groups, runtime, reports)
    print(json.dumps({"ok": combined["ok"], "status": combined["status"],
                      "execution_mode": mode, "out_dir": str(out_dir)},
                     ensure_ascii=False))
    return 0 if combined["ok"] else 1


def cmd_pause(args: argparse.Namespace) -> int:
    out_dir = Path(args.out).resolve()
    groups = parse_groups(args.groups)
    results: dict[str, Any] = {}
    for group in groups:
        gdir = group_root(out_dir, group)
        if not state_path(gdir).is_file():
            results[group] = {"ok": False, "status": "state_missing"}
            continue
        try:
            state = load_group_state(gdir, group)
        except RunRefusal as exc:
            results[group] = {"ok": False, "status": exc.status, "gaps": exc.gaps}
            continue
        artifact_gaps = verify_group_artifacts(gdir, state)
        if artifact_gaps:
            results[group] = {
                "ok": False, "status": "state_or_evidence_damaged",
                "gaps": [f"{iid}:{g}" for iid, gs in artifact_gaps.items() for g in gs],
            }
            continue
        if state.get("status") in ("completed", "rejected_sealed_choice"):
            results[group] = {"ok": True, "status": "noop_terminal",
                              "group_status": state.get("status")}
            continue
        state["paused"] = True
        state["current_day"] = state.get("current_day")  # resume pending day still paused
        save_group_state(gdir, state)
        results[group] = {"ok": True, "status": "paused",
                          "next_day_index": state.get("next_day_index"),
                          "has_pending_current_day": bool(state.get("current_day"))}
    print(json.dumps({"ok": all(r.get("ok") for r in results.values()), "groups": results},
                     ensure_ascii=False))
    return 0 if all(r.get("ok") for r in results.values()) else 2


def cmd_reopen(args: argparse.Namespace) -> int:
    out_dir = Path(args.out).resolve()
    groups = parse_groups(args.groups)
    scenario = None
    scenario_sha = None
    if getattr(args, "scenario", None):
        try:
            scenario, _, scenario_sha = core.load_scenario(Path(args.scenario))
        except core.ScenarioError as exc:
            print(json.dumps({"ok": False, "status": "scenario_invalid", "reasons": exc.reasons},
                             ensure_ascii=False))
            return 2
    runtime = runtime_dict(args, "full_local_takt")
    results: dict[str, Any] = {}
    all_ok = True
    for group in groups:
        gdir = group_root(out_dir, group)
        try:
            state = load_group_state(gdir, group)
        except RunRefusal as exc:
            results[group] = {"ok": False, "status": exc.status, "gaps": exc.gaps}
            all_ok = False
            continue
        mode = state.get("execution_mode") or "full_local_takt"
        rt = dict(runtime, execution_mode=mode)
        gaps_list: list[str] = []
        if scenario_sha is not None and scenario_sha != state.get("scenario_sha256"):
            gaps_list.append("scenario_input_changed_or_corrupted")
        if scenario is not None:
            if (state.get("budget") or {}).get("limits") != scenario.get("limits"):
                gaps_list.append("state_budget_limits_differ_from_scenario_authorization")
            expected_scope = {
                "threshold_pct": scenario.get("threshold_pct"),
                "unit": scenario.get("unit"),
            }
            if state.get("task_scope") != expected_scope:
                gaps_list.append("state_task_scope_differs_from_scenario_authorization")
        gaps_list.extend(verify_choice_inputs(state, rt))
        artifact_gaps = verify_group_artifacts(gdir, state)
        for iid, gs in artifact_gaps.items():
            gaps_list.extend(f"{iid}:{g}" for g in gs)
        gaps_list = list(dict.fromkeys(gaps_list))
        historical_metrics_full = core.build_metrics(state, mode, {})
        current_metrics_full = core.build_metrics(state, mode, artifact_gaps)
        for m in (historical_metrics_full, current_metrics_full):
            m["budget_limits"] = copy.deepcopy(state["budget"]["limits"])
        current_metrics = {k: v for k, v in current_metrics_full.items()
                           if k not in ("items", "days", "waiting_unresolved")}
        historical_metrics = {k: v for k, v in historical_metrics_full.items()
                              if k not in ("items", "days", "waiting_unresolved")}
        ok = not gaps_list and state.get("status") != "rejected_sealed_choice"
        if gaps_list:
            view_status = "invalidated_evidence" if any(
                "damaged" in g for g in gaps_list) else "input_changed"
        elif state.get("paused"):
            view_status = "paused"
        else:
            view_status = state.get("status")
        results[group] = {
            "ok": ok,
            "status": view_status,
            "group_status": state.get("status"),
            "paused": bool(state.get("paused")),
            "next_day_index": state.get("next_day_index"),
            "execution_mode": mode,
            "integrity_gaps": gaps_list,
            "current_metrics": current_metrics,
            "historical_metrics": historical_metrics,
            "state_path": str(state_path(gdir).resolve()),
            "historical_report_path": str((gdir / "report.json").resolve()),
            "history_preserved": True,
        }
        if not ok:
            all_ok = False
    print(json.dumps({"ok": all_ok, "out_dir": str(out_dir), "groups": results},
                     ensure_ascii=False))
    return 0 if all_ok else 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="R10 E06 continuous research duty experiment")
    sub = parser.add_subparsers(dest="command", required=True)

    def add_common(p: argparse.ArgumentParser, *, scenario_required: bool = True) -> None:
        if scenario_required:
            p.add_argument("--scenario", required=True)
        else:
            p.add_argument("--scenario", default=None)
        p.add_argument("--out", required=True)
        p.add_argument("--groups", default=None,
                       help="comma list from A,B,C (default all)")
        p.add_argument("--choice-packet", default=None)
        p.add_argument("--sealed-decision", default=None)
        p.add_argument("--sealed-hash-file", default=None)
        p.add_argument("--scope-binding", default=None)

    p_run = sub.add_parser("run", help="run all groups from empty state with local Takt/E05")
    add_common(p_run)
    p_run.add_argument("--controller", required=True)
    p_run.add_argument("--runner", required=True)
    p_run.add_argument("--worker", default=None)
    p_run.add_argument("--stop-after-day", default=None)
    p_run.add_argument("--stop-after-reservation", action="store_true",
                       help="deterministic interruption test hook after durable reservation")

    p_plan = sub.add_parser("plan", help="planning-only simulation; never invokes Takt/E05")
    add_common(p_plan)
    p_plan.add_argument("--stop-after-day", default=None)
    p_plan.add_argument("--stop-after-reservation", action="store_true")

    p_resume = sub.add_parser("resume", help="resume an existing run directory")
    add_common(p_resume)
    p_resume.add_argument("--controller", default=None)
    p_resume.add_argument("--runner", default=None)
    p_resume.add_argument("--worker", default=None)
    p_resume.add_argument("--stop-after-day", default=None)
    p_resume.add_argument("--stop-after-reservation", action="store_true")

    p_pause = sub.add_parser("pause", help="mark an in-progress run paused")
    p_pause.add_argument("--out", required=True)
    p_pause.add_argument("--groups", default=None)

    p_reopen = sub.add_parser("reopen", help="read-only integrity/status view; no work/cost")
    add_common(p_reopen, scenario_required=False)
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    if args.command == "run" or args.command == "plan":
        return cmd_run(args)
    if args.command == "resume":
        return cmd_resume(args)
    if args.command == "pause":
        return cmd_pause(args)
    if args.command == "reopen":
        return cmd_reopen(args)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
