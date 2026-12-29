#!/usr/bin/env python3
"""Pure planning, selection, sealed-choice validation and reporting helpers for R10 E06.

No Takt/Capsule process is started here.  Full execution lives in e06.py and
reuses the sibling E05 example (examples/e05) for the actual local review.
"""

from __future__ import annotations

import copy
import hashlib
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
E05_DIR = HERE.parent / "e05"
if str(E05_DIR) not in sys.path:
    sys.path.insert(0, str(E05_DIR))
import team_model  # noqa: E402

SCENARIO_SCHEMA = "r10-scenario-v1"
STATE_SCHEMA = "r10-e06-group-state-v1"
REPORT_SCHEMA = "r10-e06-report-v1"
COMBINED_SCHEMA = "r10-e06-combined-report-v1"
SCOPE_BINDING_SCHEMA = "r10-c-scope-binding-v1"
DEFAULT_SCOPE_BINDING = HERE / "inputs" / "c_scope_binding.json"
GROUP_ORDER = ("A", "B", "C")
BEIJING = timezone(timedelta(hours=8))


class ScenarioError(ValueError):
    def __init__(self, reasons: list[str] | str) -> None:
        self.reasons = [reasons] if isinstance(reasons, str) else list(reasons)
        super().__init__("; ".join(self.reasons))


class ChoiceValidationError(ValueError):
    def __init__(self, reasons: list[str] | str) -> None:
        self.reasons = [reasons] if isinstance(reasons, str) else list(reasons)
        super().__init__("; ".join(self.reasons))


def canonical(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha_file(path: Path) -> str:
    return sha_bytes(Path(path).read_bytes())


def dt(value: Any) -> datetime | None:
    return team_model.parse_time(value)


def dt_iso(value: datetime) -> str:
    return value.astimezone(BEIJING).isoformat(timespec="seconds")


def date_obj(value: Any) -> date | None:
    if not isinstance(value, str):
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def day_time_iso(day: dict[str, Any]) -> str:
    return f"{day['date']}T{day.get('time', '12:00:00')}+08:00"


def observation_time_iso(state: dict[str, Any]) -> str:
    """Actual processed decision time; never a future horizon end."""
    current = state.get("current_day")
    if isinstance(current, dict) and current.get("current_time"):
        return str(current["current_time"])
    processed = state.get("days_processed") or []
    if processed and isinstance(processed[-1], dict) and processed[-1].get("current_time"):
        return str(processed[-1]["current_time"])
    if state.get("created_logical_time"):
        return str(state["created_logical_time"])
    if state.get("horizon_end"):
        return str(state["horizon_end"])
    return "2025-04-25T12:00:00+08:00"


def write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f".tmp.{Path(str(path)).name}")
    # A single writer uses a deterministic temp suffix; atomic replace keeps history.
    with temporary.open("w", encoding="utf-8") as handle:
        handle.write(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
        handle.flush()
        import os
        os.fsync(handle.fileno())
    temporary.replace(path)


def read_json(path: Path) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Scenario and sealed-choice validation
# ---------------------------------------------------------------------------

def load_scenario(path: Path) -> tuple[dict[str, Any], bytes, str]:
    raw = Path(path).read_bytes()
    try:
        scenario = json.loads(raw.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise ScenarioError(f"scenario_json_invalid:{type(exc).__name__}") from exc
    reasons: list[str] = []
    if not isinstance(scenario, dict):
        raise ScenarioError("scenario_not_object")
    if scenario.get("schema") != SCENARIO_SCHEMA:
        reasons.append("scenario_schema_mismatch")
    limits = scenario.get("limits")
    if not isinstance(limits, dict):
        reasons.append("limits_missing")
    else:
        for key in ("total_attempts", "daily_attempts", "attempts_per_review", "max_items_per_day"):
            if not isinstance(limits.get(key), int) or limits.get(key) <= 0:
                reasons.append(f"limit_invalid:{key}")
        if all(isinstance(limits.get(k), int) for k in ("total_attempts", "daily_attempts", "attempts_per_review")):
            if limits["attempts_per_review"] < 2:
                reasons.append("attempts_per_review_must_be_at_least_two")
    days = scenario.get("days")
    if not isinstance(days, list) or not days:
        reasons.append("days_missing")
    else:
        seen_dates: set[str] = set()
        previous: date | None = None
        for index, day in enumerate(days):
            if not isinstance(day, dict):
                reasons.append(f"day_not_object:{index}")
                continue
            d = date_obj(day.get("date"))
            if d is None:
                reasons.append(f"day_date_invalid:{index}")
            else:
                if day["date"] in seen_dates:
                    reasons.append(f"day_duplicate:{day['date']}")
                seen_dates.add(day["date"])
                if previous is not None and d <= previous:
                    reasons.append(f"day_out_of_order:{day['date']}")
                previous = d
            t = day.get("time", "12:00:00")
            try:
                datetime.strptime(f"{day.get('date', '')}T{t}", "%Y-%m-%dT%H:%M:%S")
            except ValueError:
                reasons.append(f"day_time_invalid:{day.get('date')}")
            if day.get("authorization", "active") not in ("active", "suspended", "restored", "revoked"):
                reasons.append(f"authorization_invalid:{day.get('date')}")
            if not isinstance(day.get("events", []), list):
                reasons.append(f"events_invalid:{day.get('date')}")
    pre = scenario.get("pre_registered", [])
    if not isinstance(pre, list):
        reasons.append("pre_registered_invalid")
    else:
        for item in pre:
            if not isinstance(item, dict) or not isinstance(item.get("item_id"), str):
                reasons.append("pre_registered_item_invalid")
    if not isinstance(scenario.get("threshold_pct"), str) or not scenario.get("threshold_pct"):
        reasons.append("threshold_pct_missing")
    if not isinstance(scenario.get("unit"), str) or not scenario.get("unit"):
        reasons.append("unit_missing")
    # An empty idle horizon is valid (no future work is guaranteed); only reject
    # structurally unusable events/pre-registrations with a clean JSON error.
    if not reasons and isinstance(pre, list) and pre and isinstance(days, list) and days:
        sample_day = days[0]
        for item in pre:
            try:
                make_item_from_payload(item, sample_day,
                                       synthetic_default=bool(item.get("synthetic_control")))
            except ScenarioError as exc:
                reasons.extend(f"pre_registered_invalid:{r}" for r in exc.reasons)
    if reasons:
        raise ScenarioError(reasons)
    return scenario, raw, sha_bytes(raw)


def _sha_manifest(path: Path) -> dict[str, str]:
    """Map role names to digests from a sha256sum-style file.

    The sealed manifest keeps the original Chinese filenames.  We identify the
    packet line by '决策包' and the decision line by '决定' (excluding '决策包').
    """
    result: dict[str, str] = {}
    if not path.is_file():
        raise ChoiceValidationError("sealed_hash_file_missing")
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split()
        if len(parts) < 2 or len(parts[0]) != 64:
            raise ChoiceValidationError("sealed_hash_file_invalid")
        digest, name = parts[0].lower(), " ".join(parts[1:])
        if "决策包" in name or "packet" in name.lower():
            result["packet"] = digest
        elif "决定" in name or "decision" in name.lower():
            result["decision"] = digest
    if "packet" not in result or "decision" not in result:
        raise ChoiceValidationError("sealed_hash_file_incomplete")
    return result


def load_sealed_choice_files(packet_path: Path, decision_path: Path,
                             hash_path: Path) -> dict[str, Any]:
    manifest = _sha_manifest(hash_path)
    reasons: list[str] = []
    try:
        packet_raw = Path(packet_path).read_bytes()
    except OSError:
        raise ChoiceValidationError("sealed_packet_missing")
    try:
        decision_raw = Path(decision_path).read_bytes()
    except OSError:
        raise ChoiceValidationError("sealed_decision_missing")
    packet_sha = sha_bytes(packet_raw)
    decision_sha = sha_bytes(decision_raw)
    if packet_sha != manifest["packet"]:
        reasons.append("sealed_packet_sha256_mismatch")
    if decision_sha != manifest["decision"]:
        reasons.append("sealed_decision_sha256_mismatch")
    try:
        packet = json.loads(packet_raw.decode("utf-8"))
        decision = json.loads(decision_raw.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise ChoiceValidationError(f"sealed_json_invalid:{type(exc).__name__}") from exc
    if reasons:
        raise ChoiceValidationError(reasons)
    return {
        "packet": packet,
        "decision": decision,
        "packet_sha256": packet_sha,
        "decision_sha256": decision_sha,
        "hash_file_sha256": sha_file(hash_path),
    }


def validate_sealed_choice(loaded: dict[str, Any], scenario: dict[str, Any],
                           state: dict[str, Any], day: dict[str, Any],
                           day_remaining: int, total_remaining: int,
                           scope_binding: dict[str, Any] | None = None) -> dict[str, Any]:
    packet = loaded["packet"]
    decision = loaded["decision"]
    reasons: list[str] = []
    if not isinstance(packet, dict):
        raise ChoiceValidationError("sealed_packet_not_object")
    if not isinstance(decision, dict):
        raise ChoiceValidationError("sealed_decision_not_object")
    for field in ("packet_id", "as_of", "mandate", "limits", "candidates"):
        if field not in packet:
            reasons.append(f"sealed_packet_missing:{field}")
    for field in ("packet_id", "selected", "deferred", "reason", "follow_up"):
        if field not in decision:
            reasons.append(f"sealed_decision_missing:{field}")
    if reasons:
        raise ChoiceValidationError(reasons)

    if not isinstance(packet["packet_id"], str) or packet["packet_id"] != decision.get("packet_id"):
        reasons.append("sealed_packet_id_mismatch")
    if not isinstance(decision.get("reason"), str) or not decision["reason"].strip():
        reasons.append("sealed_reason_missing")
    if not isinstance(decision.get("follow_up"), str) or not decision["follow_up"].strip():
        reasons.append("sealed_follow_up_missing")

    packet_as_of = dt(packet.get("as_of"))
    current_time = dt(day_time_iso(day))
    if packet_as_of is None or current_time is None:
        reasons.append("sealed_time_invalid")
    elif packet_as_of != current_time:
        reasons.append("sealed_packet_as_of_mismatch_current_day")

    candidates = packet.get("candidates")
    if not isinstance(candidates, list) or not candidates:
        reasons.append("sealed_candidates_missing")
        candidates = []
    candidate_by_id: dict[str, dict[str, Any]] = {}
    candidate_order: list[str] = []
    for cand in candidates:
        if not isinstance(cand, dict) or not isinstance(cand.get("id"), str):
            reasons.append("sealed_candidate_invalid")
            continue
        cid = cand["id"]
        if cid in candidate_by_id:
            reasons.append(f"sealed_candidate_duplicate:{cid}")
            continue
        candidate_by_id[cid] = cand
        candidate_order.append(cid)
        for key in ("arrived", "priority", "due", "fact"):
            if key not in cand:
                reasons.append(f"sealed_candidate_missing:{cid}:{key}")
        arrived = None
        try:
            arrived = datetime.strptime(str(cand.get("arrived")), "%H:%M").time()
        except ValueError:
            reasons.append(f"sealed_candidate_arrived_invalid:{cid}")
        if arrived is not None and packet_as_of is not None:
            if arrived > packet_as_of.time():
                reasons.append(f"sealed_candidate_arrived_after_as_of:{cid}")

    selected = decision.get("selected")
    deferred = decision.get("deferred")
    if not isinstance(selected, list) or not isinstance(deferred, list):
        reasons.append("sealed_selection_not_list")
        selected, deferred = [], []
    if any(not isinstance(x, str) for x in selected + deferred):
        reasons.append("sealed_selection_non_string")
        selected_s = [x for x in selected if isinstance(x, str)]
        deferred_s = [x for x in deferred if isinstance(x, str)]
    else:
        selected_s, deferred_s = list(selected), list(deferred)
    if len(set(selected_s)) != len(selected_s):
        reasons.append("sealed_selected_duplicate")
    if len(set(deferred_s)) != len(deferred_s):
        reasons.append("sealed_deferred_duplicate")
    if set(selected_s) & set(deferred_s):
        reasons.append("sealed_partition_overlap")
    if set(selected_s) | set(deferred_s) != set(candidate_by_id):
        reasons.append("sealed_partition_incomplete_or_extra")
    if any(x not in candidate_by_id for x in selected_s + deferred_s):
        reasons.append("sealed_unknown_candidate_id")

    packet_limits = packet.get("limits")
    if not isinstance(packet_limits, dict):
        reasons.append("sealed_packet_limits_invalid")
        packet_limits = {}
    limits = scenario.get("limits") or {}
    for key in ("available_attempts", "attempts_per_review", "max_items"):
        if not isinstance(packet_limits.get(key), int) or packet_limits.get(key) <= 0:
            reasons.append(f"sealed_packet_limit_invalid:{key}")
    packet_available = packet_limits.get("available_attempts")
    packet_per_review = packet_limits.get("attempts_per_review")
    packet_max_items = packet_limits.get("max_items")
    if packet_per_review != limits.get("attempts_per_review"):
        reasons.append("sealed_limits_attempts_per_review_mismatch")
    if packet_max_items != limits.get("max_items_per_day"):
        reasons.append("sealed_limits_max_items_mismatch")
    expected_available = min(int(limits.get("daily_attempts", 0)),
                             int(limits.get("total_attempts", 0)))
    if packet_available != expected_available:
        reasons.append("sealed_limits_available_attempts_mismatch")
    if packet_available != min(day_remaining, total_remaining):
        reasons.append("sealed_limits_current_available_attempts_mismatch")
    if isinstance(packet_max_items, int) and len(selected_s) > packet_max_items:
        reasons.append("sealed_selected_exceeds_max_items")
    if isinstance(packet_per_review, int) and isinstance(packet_available, int):
        if len(selected_s) * packet_per_review > packet_available:
            reasons.append("sealed_selected_exceeds_available_attempts")
    if isinstance(limits.get("attempts_per_review"), int):
        cost = len(selected_s) * limits["attempts_per_review"]
        if cost > day_remaining:
            reasons.append("sealed_selected_exceeds_day_remaining")
        if cost > total_remaining:
            reasons.append("sealed_selected_exceeds_total_remaining")

    items = state.get("items") or {}
    current_time = day_time_iso(day)
    task_scope = {
        "threshold_pct": scenario.get("threshold_pct", "10"),
        "unit": scenario.get("unit", "万元"),
    }
    ready_ids = sorted(
        iid for iid, item in items.items()
        if isinstance(item, dict) and item.get("status", "ready") == "ready"
        and not item_review_gaps(item, current_time, task_scope)
    )
    if set(ready_ids) != set(candidate_by_id):
        reasons.append("sealed_candidates_differ_from_visible_ready_items")
    for cid in candidate_order:
        cand = candidate_by_id[cid]
        item = items.get(cid)
        if not isinstance(item, dict):
            reasons.append(f"sealed_candidate_not_visible:{cid}")
            continue
        if item.get("status", "ready") != "ready":
            reasons.append(f"sealed_candidate_not_ready:{cid}")
        gaps_ready = item_review_gaps(item, current_time, task_scope)
        if gaps_ready:
            reasons.append(f"sealed_candidate_not_executable:{cid}:{','.join(gaps_ready)}")
        if item.get("priority") != cand.get("priority"):
            reasons.append(f"sealed_candidate_priority_mismatch:{cid}")
        if item.get("due") != cand.get("due"):
            reasons.append(f"sealed_candidate_due_mismatch:{cid}")
        if item.get("fact") != cand.get("fact"):
            reasons.append(f"sealed_candidate_fact_mismatch:{cid}")
        item_arrived = dt(item.get("arrived"))
        try:
            cand_arrived = datetime.strptime(str(cand.get("arrived")), "%H:%M").time()
        except ValueError:
            cand_arrived = None
        expected_arrival = None
        if packet_as_of is not None and cand_arrived is not None:
            expected_arrival = packet_as_of.replace(
                hour=cand_arrived.hour, minute=cand_arrived.minute,
                second=0, microsecond=0).astimezone(BEIJING)
        if (item_arrived is None or expected_arrival is None
                or item_arrived.astimezone(BEIJING) != expected_arrival):
            reasons.append(f"sealed_candidate_arrived_datetime_mismatch:{cid}")

    # Post-seal applicability binding (authorization scope + first-day visible work
    # versions only; deliberately does NOT bind later-day events).
    if scope_binding is None:
        try:
            scope_binding = read_json(DEFAULT_SCOPE_BINDING)
        except Exception:  # noqa: BLE001
            scope_binding = None
    if not isinstance(scope_binding, dict):
        reasons.append("c_scope_binding_missing_or_invalid")
    else:
        computed = compute_scope_binding(scenario, items, day, packet)
        if scope_binding.get("schema") != SCOPE_BINDING_SCHEMA:
            reasons.append("c_scope_binding_schema_mismatch")
        expected_scope = scope_binding.get("scope") if isinstance(scope_binding.get("scope"), dict) else {}
        computed_scope = computed["scope"]
        if expected_scope.get("packet_id") != computed_scope.get("packet_id"):
            reasons.append("sealed_packet_id_scope_mismatch")
        if expected_scope.get("threshold_pct") != computed_scope.get("threshold_pct"):
            reasons.append("sealed_authorization_threshold_mismatch")
        if expected_scope.get("unit") != computed_scope.get("unit"):
            reasons.append("sealed_authorization_unit_mismatch")
        if (expected_scope.get("packet_mandate_sha256") != computed_scope.get("packet_mandate_sha256")
                or expected_scope.get("packet_limits") != computed_scope.get("packet_limits")
                or expected_scope.get("packet_as_of") != computed_scope.get("packet_as_of")
                or expected_scope.get("competition_day") != computed_scope.get("competition_day")):
            reasons.append("sealed_task_scope_mismatch")
        if scope_binding.get("scope_sha256") != computed["scope_sha256"] and not any(
                r.startswith("sealed_authorization_") or r in (
                    "sealed_packet_id_scope_mismatch", "sealed_task_scope_mismatch")
                for r in reasons):
            reasons.append("sealed_scope_binding_sha256_mismatch")
        if scope_binding.get("work_version_sha256") != computed["work_version_sha256"]:
            reasons.append("sealed_first_day_work_version_mismatch")

    if reasons:
        raise ChoiceValidationError(sorted(set(reasons)))
    return {
        "validated": True,
        "packet_id": packet["packet_id"],
        "as_of": packet["as_of"],
        "selected": selected_s,
        "deferred": deferred_s,
        "candidate_ids": candidate_order,
        "limits": copy.deepcopy(packet_limits),
        "reason": decision["reason"],
        "follow_up": decision["follow_up"],
        "packet_sha256": loaded["packet_sha256"],
        "decision_sha256": loaded["decision_sha256"],
        "hash_file_sha256": loaded["hash_file_sha256"],
        "source": "r10_负责人首次决定.json (sealed input; not hardcoded in policy)",
    }


# ---------------------------------------------------------------------------
# Item registration / E05 delegation
# ---------------------------------------------------------------------------

def public_item_view(item: dict[str, Any]) -> dict[str, Any]:
    """Facts visible to a review delegation/selection; no future text or results."""
    return {
        "item_id": item.get("item_id"),
        "priority": item.get("priority"),
        "due": item.get("due"),
        "arrived": item.get("arrived"),
        "fact": item.get("fact"),
        "enters_summary_on_due": bool(item.get("enters_summary_on_due")),
        "synthetic_control": bool(item.get("synthetic_control")),
        "subject": item.get("subject"),
        "commitment_due": item.get("commitment_due"),
        "prior": copy.deepcopy(item.get("prior")),
        "mandate": item.get("mandate"),
        "materials": copy.deepcopy(item.get("materials")),
        "evidence_ready": bool(item.get("evidence_ready", True)),
    }


def item_version(view: dict[str, Any]) -> str:
    return sha_text(canonical(view))


def make_item_from_payload(payload: dict[str, Any], day: dict[str, Any],
                           *, synthetic_default: bool = False) -> dict[str, Any]:
    reasons: list[str] = []
    item_id = payload.get("item_id")
    if not isinstance(item_id, str) or not item_id:
        reasons.append("item_id_missing")
    priority = payload.get("priority")
    if not isinstance(priority, int) or priority not in (1, 2, 3):
        reasons.append("priority_invalid")
    due = payload.get("due")
    if date_obj(due) is None:
        reasons.append("due_invalid")
    if not isinstance(payload.get("fact"), str) or not payload.get("fact"):
        reasons.append("fact_missing")
    if not isinstance(payload.get("mandate"), str) or not payload.get("mandate"):
        reasons.append("mandate_missing")
    if not isinstance(payload.get("prior"), dict):
        reasons.append("prior_missing")
    materials = payload.get("materials")
    if not isinstance(materials, list) or not materials:
        reasons.append("materials_missing")
    else:
        for doc in materials:
            if not isinstance(doc, dict) or not isinstance(doc.get("id"), str):
                reasons.append("material_invalid")
                break
    if reasons:
        raise ScenarioError([f"{item_id or 'item'}:{r}" for r in reasons])
    current = dt_iso(dt(day_time_iso(day)))  # type: ignore[arg-type]
    arrived = payload.get("arrived") or current
    if dt(arrived) is None:
        raise ScenarioError(f"{item_id}:arrived_invalid")
    evidence_ready = bool(payload.get("evidence_ready", True))
    item = public_item_view(payload)
    item.update({
        "item_id": item_id,
        "arrived": arrived,
        "registered_at": current,
        "registered_day": day["date"],
        "evidence_ready": evidence_ready,
        "version": item_version(item),
        "status": "ready" if evidence_ready else "pending_evidence",
        "first_executable_at": arrived if evidence_ready else None,
        "waiting_since": arrived if evidence_ready else current,
        "selected_history": [],
        "reservations": [],
        "history": [],
        "e05": None,
        "decision": None,
        "audit": None,
        "completed_at": None,
        "completed_day": None,
        "gaps": [],
        "synthetic_default": synthetic_default,
    })
    if payload.get("pre_registered") or payload.get("commitment_due"):
        item["pre_registered"] = bool(payload.get("pre_registered"))
        if payload.get("commitment_due"):
            # Prior material exists, but review work is created only when the
            # pre-registered commitment reaches its due day.
            item["status"] = "waiting_commitment"
            item["first_executable_at"] = None
            item["waiting_since"] = f"{payload['commitment_due']}T12:00:00+08:00"
        elif not evidence_ready:
            item["status"] = "pending_evidence"
            item["first_executable_at"] = None
    return item


def item_review_gaps(item: dict[str, Any], review_time_iso: str,
                     scenario_or_scope: dict[str, Any] | None = None) -> list[str]:
    """Return structural evidence readiness gaps at this logical time (no answer).

    Materials whose available_at is after the current day's as-of are not
    visible/acquirable yet and cannot consume a review slot.
    """
    if not item.get("evidence_ready", True):
        return ["evidence_not_ready"]
    current = dt(review_time_iso)
    if current is None:
        return ["review_time_invalid"]
    docs_visible: list[dict[str, Any]] = []
    has_original = False
    has_correction = False
    for doc in item.get("materials") or []:
        if not isinstance(doc, dict):
            return ["material_invalid"]
        if doc.get("evidence_incomplete"):
            return ["evidence_incomplete_document"]
        available = dt(doc.get("available_at"))
        if available is None:
            return ["material_available_at_invalid"]
        if available > current:
            continue
        docs_visible.append(doc)
        if doc.get("kind") == "original":
            has_original = True
        if doc.get("kind") == "correction":
            has_correction = True
    gaps: list[str] = []
    if not has_original:
        gaps.append("original_not_available")
    if not has_correction:
        gaps.append("correction_not_available")
    if gaps:
        return gaps
    scope = scenario_or_scope or {}
    synthetic_delegation = {
        "work_id": f"check-{item.get('item_id', 'unknown')}",
        "as_of": review_time_iso,
        "mandate": item.get("mandate"),
        "threshold_pct": str(scope.get("threshold_pct", "10")),
        "unit": scope.get("unit", "万元"),
        "prior": copy.deepcopy(item.get("prior")),
        "documents": docs_visible,
        "appointments": {"lead": "L01", "analyst": "A01", "reviewer": "V01"},
        "budget": {"max_attempts": 2},
    }
    structure = team_model.material_structure_gaps(synthetic_delegation)
    return [f"material_structure:{g}" for g in structure]


def compute_scope_binding(scenario: dict[str, Any], items: dict[str, Any],
                          day: dict[str, Any], packet: dict[str, Any]) -> dict[str, Any]:
    """Bind C's sealed choice to authorization scope + first-day work versions.

    This is a post-seal applicability binding for first competition day only;
    later-day events are intentionally excluded so future changes do not alter
    the past.  It does not include the selected ids themselves.
    """
    scope = {
        "packet_id": packet.get("packet_id"),
        "packet_mandate_sha256": sha_text(str(packet.get("mandate") or "")),
        "packet_limits": copy.deepcopy(packet.get("limits")),
        "packet_as_of": packet.get("as_of"),
        "competition_day": day.get("date"),
        "threshold_pct": scenario.get("threshold_pct"),
        "unit": scenario.get("unit"),
    }
    candidate_ids = sorted(
        str(cand.get("id")) for cand in (packet.get("candidates") or [])
        if isinstance(cand, dict)
    )
    views: list[dict[str, Any]] = []
    for cid in candidate_ids:
        item = items.get(cid)
        if isinstance(item, dict):
            # Public work view only (independent of internal state/registration fields).
            views.append(public_item_view(item))
        else:
            views.append({"missing_candidate_id": cid})
    work_obj = {"candidate_ids": candidate_ids, "work_views": views}
    return {
        "schema": SCOPE_BINDING_SCHEMA,
        "scope": scope,
        "scope_sha256": sha_text(canonical(scope)),
        "work_version_sha256": sha_text(canonical(work_obj)),
        "note": (
            "Post-seal applicability binding: authorization threshold/unit/packet scope "
            "and first competition day visible candidate work versions only. Not seen "
            "by the original decision maker and does not bind later-day events."
        ),
    }


def build_e05_delegation(item: dict[str, Any], scenario: dict[str, Any],
                         review_time_iso: str) -> dict[str, Any]:
    """Build one single-item E05 delegation from materials visible at review time."""
    review_dt = dt(review_time_iso)
    docs: list[dict[str, Any]] = []
    for raw in item.get("materials") or []:
        doc = copy.deepcopy(raw)
        available = dt(doc.get("available_at"))
        if available is not None and review_dt is not None and available > review_dt:
            continue
        if doc.get("evidence_incomplete"):
            continue
        docs.append(doc)
    work_id = f"R10-{item['item_id']}-{str(item.get('version', ''))[:10]}"
    return {
        "work_id": work_id,
        "as_of": review_time_iso,
        "mandate": item.get("mandate"),
        "threshold_pct": scenario.get("threshold_pct", "10"),
        "unit": scenario.get("unit", "万元"),
        "prior": copy.deepcopy(item.get("prior")),
        "documents": docs,
        "appointments": {"lead": "L01", "analyst": "A01", "reviewer": "V01"},
        "budget": {
            "max_attempts": int((scenario.get("limits") or {}).get("attempts_per_review", 2))
        },
    }


# ---------------------------------------------------------------------------
# Selection and budget helpers
# ---------------------------------------------------------------------------

def budget_summary(state: dict[str, Any]) -> dict[str, Any]:
    limits = state["budget"]["limits"]
    reservations = state["budget"].get("reservations", [])
    committed = sum(int(r.get("attempts", 0)) for r in reservations)
    used = sum(int(r.get("actual_attempts") or 0) for r in reservations)
    pending = sum(int(r.get("attempts", 0)) for r in reservations
                  if r.get("status") in ("reserved", "unknown"))
    days: dict[str, dict[str, int]] = {}
    for r in reservations:
        day = r.get("day") or "unknown"
        info = days.setdefault(day, {"committed": 0, "used": 0, "reserved_pending": 0})
        info["committed"] += int(r.get("attempts", 0))
        info["used"] += int(r.get("actual_attempts") or 0)
        if r.get("status") in ("reserved", "unknown"):
            info["reserved_pending"] += int(r.get("attempts", 0))
    for day in state.get("days_processed", []):
        if isinstance(day, dict) and day.get("date"):
            days.setdefault(day["date"], {"committed": 0, "used": 0, "reserved_pending": 0})
    return {
        "limits": copy.deepcopy(limits),
        "committed_total": committed,
        "used_total": used,
        "reserved_pending_total": pending,
        "remaining_total": int(limits["total_attempts"]) - committed,
        "days": days,
    }


def select_candidates(state: dict[str, Any], group: str, day: dict[str, Any],
                      sealed_choice: dict[str, Any] | None = None,
                      scenario: dict[str, Any] | None = None) -> dict[str, Any]:
    """Choose items for one day without executing them.

    Selection sees only registered public facts and budget state, never E05
    answers, ratios, future events, or the sealed selection except as an
    explicit validated input on C's first competitive day.
    """
    limits = state["budget"]["limits"]
    summary = budget_summary(state)
    date_str = day["date"]
    day_used = summary["days"].get(date_str, {}).get("committed", 0)
    day_remaining = int(limits["daily_attempts"]) - day_used
    total_remaining = summary["remaining_total"]
    per_review = int(limits["attempts_per_review"])
    current_time = dt_iso(dt(day_time_iso(day)))  # type: ignore[arg-type]
    items = state["items"]
    task_scope = scenario or state.get("task_scope") or {
        "threshold_pct": "10", "unit": "万元",
    }

    ready: list[dict[str, Any]] = []
    unavailable_deferred: list[dict[str, Any]] = []
    for item in sorted(items.values(), key=lambda it: it["item_id"]):
        if item.get("status") != "ready":
            continue
        gaps = item_review_gaps(item, current_time, task_scope)
        if gaps:
            reason = "materials_not_available" if any(
                "not_available" in g for g in gaps) else "missing_evidence"
            unavailable_deferred.append({
                "item_id": item["item_id"], "reason": reason, "detail": gaps,
            })
        else:
            ready.append(item)
    nonready_deferred: list[dict[str, Any]] = []
    for iid in sorted(items):
        item = items[iid]
        status = item.get("status")
        if status == "ready":
            continue
        if status in ("completed", "completed_simulated", "invalidated_evidence"):
            continue
        if status == "pending_evidence":
            reason = "missing_evidence"
        elif status == "waiting_commitment":
            reason = "commitment_not_due"
        elif status in ("pending_review", "unknown_attempt", "failed"):
            reason = "previous_attempts_not_completed"
        elif status in ("reserved", "executing"):
            reason = "reserved_attempt_in_progress"
        else:
            reason = f"status_{status}"
        nonready_deferred.append({"item_id": iid, "reason": reason})
    nonready_deferred += unavailable_deferred

    if not state.get("authorization_active", True):
        deferred = [{"item_id": it["item_id"], "reason": "authorization_suspended"} for it in ready]
        deferred += nonready_deferred
        return {
            "rule": "A" if group == "A" else ("C_sealed" if group == "C" and sealed_choice else "B"),
            "candidates_order": [], "selected": [], "deferred": deferred,
            "skipped_reason": "authorization_suspended",
            "capacity": 0, "budget_before": summary, "current_time": current_time,
        }

    capacity = max(0, min(int(limits["max_items_per_day"]),
                          day_remaining // per_review,
                          total_remaining // per_review))
    if capacity == 0 or not ready:
        if not ready:
            skip = "no_executable_items"
        elif total_remaining < per_review:
            skip = "total_budget_exhausted"
        elif day_remaining < per_review:
            skip = "daily_budget_exhausted"
        else:
            skip = "no_capacity"
        deferred = [{"item_id": it["item_id"], "reason": skip} for it in ready] + nonready_deferred
        return {
            "rule": "B", "candidates_order": [], "selected": [], "deferred": deferred,
            "skipped_reason": skip, "capacity": capacity,
            "budget_before": summary, "current_time": current_time,
        }

    sorted_ready = sorted(ready, key=lambda it: (
        (-int(it["priority"]), date_obj(it["due"]), dt(it["first_executable_at"]) or dt(it["registered_at"]), it["item_id"])
    ))
    if group == "A":
        ordered = sorted(ready, key=lambda it: (
            dt(it["first_executable_at"]) or dt(it["registered_at"]), it["item_id"]))
        rule = "A_arrival_first_executable_then_id"
    elif group == "C" and sealed_choice is not None:
        by_id = {it["item_id"]: it for it in ready}
        selected_ids = list(sealed_choice.get("selected") or [])
        ordered = [by_id[i] for i in selected_ids if i in by_id]
        rule = "C_sealed_first_decision"
    else:
        ordered = sorted_ready
        rule = "B_priority_due_first_executable_id"

    if group == "C" and sealed_choice is not None:
        # Validation already bounded the sealed selection by quota; still never
        # silently fall back to B if anything is inconsistent.
        selected_items = ordered[:capacity] if len(ordered) <= capacity else ordered[:capacity]
        if len(ordered) > capacity or len(selected_items) != len(ordered):
            raise ChoiceValidationError("sealed_selected_exceeds_current_capacity")
    else:
        selected_items = ordered[:capacity]
    selected_ids = [it["item_id"] for it in selected_items]
    selected_set = set(selected_ids)
    remaining_total_after = total_remaining - len(selected_items) * per_review
    remaining_day_after = day_remaining - len(selected_items) * per_review
    deferred: list[dict[str, Any]] = []
    for it in ready:
        if it["item_id"] in selected_set:
            continue
        if remaining_total_after < per_review:
            reason = "total_budget_exhausted"
        elif remaining_day_after < per_review:
            reason = "daily_budget_exhausted"
        else:
            reason = "daily_capacity"
        deferred.append({"item_id": it["item_id"], "reason": reason})
    deferred += nonready_deferred
    return {
        "rule": rule,
        "candidates_order": [it["item_id"] for it in ordered],
        "selected": selected_ids,
        "deferred": deferred,
        "skipped_reason": None,
        "capacity": capacity,
        "budget_before": summary,
        "current_time": current_time,
    }


# ---------------------------------------------------------------------------
# Decision audit and metrics
# ---------------------------------------------------------------------------

def audit_decision(delegation: dict[str, Any], decision: dict[str, Any] | None) -> dict[str, Any]:
    """Independent lead-style recomputation from public materials (post-review)."""
    evidence = team_model.reference_evidence(delegation)
    ref = evidence.get("reference")
    if not isinstance(decision, dict):
        return {
            "ok": False, "reasons": ["missing_decision"],
            "expected_judgment": (ref or {}).get("judgment"),
            "expected_ratio_pct": (ref or {}).get("ratio_pct"),
            "actual_judgment": None, "actual_ratio_pct": None,
            "reference_gaps": list(evidence.get("gaps") or []),
        }
    actual_judgment = decision.get("adopted_judgment")
    actual_ratio = decision.get("adopted_ratio_pct")
    reasons: list[str] = []
    if evidence.get("gaps") or not isinstance(ref, dict):
        reasons.append("reference_unavailable")
        return {
            "ok": False, "reasons": reasons,
            "expected_judgment": None, "expected_ratio_pct": None,
            "actual_judgment": actual_judgment, "actual_ratio_pct": actual_ratio,
            "reference_gaps": list(evidence.get("gaps") or []),
        }
    if actual_judgment != ref.get("judgment"):
        reasons.append("judgment_mismatch")
    if actual_ratio != ref.get("ratio_pct"):
        reasons.append("ratio_mismatch")
    # A completed review must actually adopt a judgment; pending is not a usable update.
    if decision.get("status") != "adopted":
        reasons.append("decision_not_adopted")
    return {
        "ok": not reasons,
        "reasons": reasons,
        "expected_judgment": ref.get("judgment"),
        "expected_ratio_pct": ref.get("ratio_pct"),
        "expected_base_amount": ref.get("base_amount"),
        "expected_current_amount": ref.get("current_amount"),
        "expected_citations": ref.get("citations"),
        "actual_judgment": actual_judgment,
        "actual_ratio_pct": actual_ratio,
        "reference_gaps": list(evidence.get("gaps") or []),
    }


def item_is_completed(item: dict[str, Any]) -> bool:
    return item.get("status") in ("completed", "completed_simulated")


def item_is_usable(item: dict[str, Any], integrity_gaps: set[str] | None = None) -> bool:
    if not item_is_completed(item):
        return False
    if integrity_gaps and item.get("item_id") in integrity_gaps:
        return False
    audit = item.get("audit") or {}
    return bool(audit.get("ok"))


def item_critical(item: dict[str, Any]) -> bool:
    return item.get("priority") == 3 or bool(item.get("enters_summary_on_due"))


def build_metrics(state: dict[str, Any], execution_mode: str,
                  integrity_gaps_by_item: dict[str, list[str]] | None = None) -> dict[str, Any]:
    integrity_gaps_by_item = integrity_gaps_by_item or {}
    items = state.get("items") or {}
    observation_iso = observation_time_iso(state)
    horizon_end = dt(observation_iso)
    observation_date = horizon_end.date() if horizon_end is not None else None
    summary = budget_summary(state)
    item_rows: dict[str, Any] = {}
    on_time = 0
    late = 0
    wrong_updates = 0
    critical_total = 0
    critical_on_time = 0
    critical_late = 0
    critical_unfinished = 0
    critical_unfinished_overdue = 0
    unresolved_overdue = 0
    unresolved: list[str] = []
    waiting: list[dict[str, Any]] = []
    duplicate_executions = 0
    completed_rows = 0
    unusable_completed = 0
    owner_interventions = int(state.get("owner_intervention_count", 0))
    local_elapsed_ms_total = 0
    for iid in sorted(items):
        item = items[iid]
        gaps = list(integrity_gaps_by_item.get(iid, []))
        usable = item_is_usable(item, set(integrity_gaps_by_item) if integrity_gaps_by_item else None)
        completed = item_is_completed(item)
        critical = item_critical(item)
        if critical:
            critical_total += 1
        completed_date = date_obj(item.get("completed_day"))
        due_date = date_obj(item.get("due"))
        is_on_time = bool(usable and completed_date and due_date and completed_date <= due_date)
        is_late = bool(usable and completed_date and due_date and completed_date > due_date)
        if completed and usable:
            completed_rows += 1
        if completed and not usable:
            unusable_completed += 1
        if is_on_time:
            on_time += 1
        if is_late:
            late += 1
        audit = item.get("audit") or {}
        if completed and not audit.get("ok"):
            wrong_updates += 1
        overdue_unfinished = bool(
            due_date is not None and observation_date is not None
            and due_date < observation_date
        )
        if critical:
            if is_on_time:
                critical_on_time += 1
            elif is_late:
                critical_late += 1
            else:
                critical_unfinished += 1
                if overdue_unfinished:
                    critical_unfinished_overdue += 1
        if not usable:
            unresolved.append(iid)
            if overdue_unfinished:
                unresolved_overdue += 1
            start = dt(item.get("waiting_since")) or dt(item.get("first_executable_at")) or dt(item.get("registered_at"))
            if start is not None and horizon_end is not None:
                hours = max(0.0, (horizon_end - start).total_seconds() / 3600.0)
                waiting.append({"item_id": iid, "waiting_hours": round(hours, 2),
                                "waiting_since": dt_iso(start)})
        res = [r for r in (state["budget"].get("reservations") or []) if r.get("item_id") == iid]
        e05_info = item.get("e05") if isinstance(item.get("e05"), dict) else {}
        local_elapsed_ms_total += int(e05_info.get("local_elapsed_ms_total") or 0)
        starts = sum(int(r.get("execution_starts") or 0) for r in res)
        if starts > 1:
            duplicate_executions += starts - 1
        reservations_for_item = len(res)
        if reservations_for_item > 1:
            duplicate_executions += reservations_for_item - 1
        item_rows[iid] = {
            "item_id": iid,
            "priority": item.get("priority"),
            "due": item.get("due"),
            "arrived": item.get("arrived"),
            "first_executable_at": item.get("first_executable_at"),
            "fact": item.get("fact"),
            "synthetic_control": bool(item.get("synthetic_control")),
            "critical": critical,
            "status": item.get("status"),
            "usable": usable,
            "completed": completed,
            "completed_at": item.get("completed_at"),
            "completed_day": item.get("completed_day"),
            "on_time": is_on_time,
            "late": is_late,
            "decision": copy.deepcopy(item.get("decision")),
            "audit": copy.deepcopy(item.get("audit")),
            "prior": copy.deepcopy(item.get("prior")),
            "version": item.get("version"),
            "selected_history": copy.deepcopy(item.get("selected_history") or []),
            "reservations": copy.deepcopy(res),
            "e05": copy.deepcopy(item.get("e05")),
            "gaps": list(item.get("gaps") or []) + gaps,
            "waiting_since": item.get("waiting_since"),
        }
    waiting_sorted = sorted(waiting, key=lambda w: (-w["waiting_hours"], w["item_id"]))
    longest = waiting_sorted[0] if waiting_sorted else None
    integrity_damage = any(
        "damaged" in g or "invalidated" in g
        for gs in integrity_gaps_by_item.values() for g in gs
    )
    auth_still_restricted = not bool(state.get("authorization_active", True))
    rejected_choice = state.get("status") == "rejected_sealed_choice"
    owner_required = bool(auth_still_restricted or integrity_damage or rejected_choice)
    if rejected_choice:
        owner_note = (
            "需所有者重新确认适用授权/任务范围与首个竞争日工作版本，或重新封存有效决定；"
            "本地程序未静默回退到 B，也未花费核查额度。"
        )
    elif auth_still_restricted:
        owner_note = "授权在观察时点仍处于撤权/暂停状态，是否恢复授权或调整预算需所有者决定。"
    elif integrity_damage:
        owner_note = "输入或已封存产物完整性受损，是否批准修复后重新核查需所有者决定；未自动重跑。"
    else:
        owner_note = (
            "固定授权与既有预算内不需要所有者追加预算、重派或批准；"
            "历史迟延、已补做迟延、待补证和预设恢复日的暂停仅向所有者披露并由团队按复查条件跟进。"
            "需要所有者决定的当前事项：无。"
        )
    days = []
    for day in state.get("days_processed", []):
        item_day = copy.deepcopy(day)
        item_day["budget"] = budget_summary_for_day(state, day.get("date"))
        days.append(item_day)
    return {
        "on_time_completed": on_time,
        "late_completed": late,
        "completed_valid_total": completed_rows,
        "unusable_completed_total": unusable_completed,
        "total_valid_duties": len(items),
        "critical_total": critical_total,
        "critical_on_time": critical_on_time,
        "critical_late": critical_late,
        "critical_unfinished": critical_unfinished,
        "critical_unfinished_overdue": critical_unfinished_overdue,
        "critical_overdue": critical_late + critical_unfinished_overdue,
        "wrong_updates": wrong_updates,
        "unresolved_count": len(unresolved),
        "unresolved_items": sorted(unresolved),
        "unresolved_overdue_count": unresolved_overdue,
        "unresolved_not_yet_due_count": len(unresolved) - unresolved_overdue,
        "observation_time": observation_iso,
        "max_waiting_hours_unresolved": longest["waiting_hours"] if longest else 0.0,
        "max_waiting_item_unresolved": longest["item_id"] if longest else None,
        "duplicate_executions": duplicate_executions,
        "budget_used_total": summary["used_total"],
        "budget_committed_total": summary["committed_total"],
        "budget_reserved_pending_total": summary["reserved_pending_total"],
        "budget_remaining_total": summary["remaining_total"],
        "management_decisions": len(state.get("management_decisions") or []),
        "management_attempt_equivalents": 0,
        "owner_interventions": owner_interventions,
        "owner_intervention_required": owner_required,
        "owner_intervention_note": owner_note,
        "local_elapsed_ms_total": local_elapsed_ms_total,
        "local_elapsed_ms_note": (
            "plan_only_simulated has no Takt runtime elapsed time (0); "
            "full_local_takt sums E05 reported role local_elapsed_ms."
        ),
        "existing_session_management_decisions": 1 if state.get("group") == "C" else 0,
        "existing_session_management_cost": "unknown" if state.get("group") == "C" else "not_applicable",
        "local_answer_model_calls": 0,
        "model_management_usage": "unknown",
        "execution_mode": execution_mode,
        "items": item_rows,
        "days": days,
        "waiting_unresolved": waiting_sorted,
        "denominators_note": (
            "Observation time is the actual last processed decision time (never a future horizon end). "
            "total_valid_duties = all valid duties registered as of observation time (7 in the full default run); "
            "on_time_completed/late_completed count usable adopted reviews compared with due date inclusive; "
            "critical = priority 3 or due-day summary item; unresolved = not usable completed; "
            "critical_overdue = late critical + unfinished critical whose due date is strictly before observation date; "
            "waiting hours measured from first executable/waiting start to observation time."
        ),
    }


def budget_summary_for_day(state: dict[str, Any], date_str: str | None) -> dict[str, int]:
    if not date_str:
        return {"committed": 0, "used": 0, "reserved_pending": 0}
    info = {"committed": 0, "used": 0, "reserved_pending": 0}
    for r in state["budget"].get("reservations", []):
        if r.get("day") != date_str:
            continue
        info["committed"] += int(r.get("attempts", 0))
        info["used"] += int(r.get("actual_attempts") or 0)
        if r.get("status") in ("reserved", "unknown"):
            info["reserved_pending"] += int(r.get("attempts", 0))
    return info


def render_owner_brief(report: dict[str, Any]) -> str:
    metrics = report["metrics"]
    group = report.get("group")
    mode = report.get("execution_mode")
    real = report.get("real_takt_execution")
    lines = [
        f"# R10 E06 所有者简报（{group} 组）",
        "",
        f"- 执行模式：`{mode}`；真实本地 Takt/Capsule 执行：`{bool(real)}`；真实模型调用：0。",
        f"- 观察时点（已处理最后决策时点）：`{metrics.get('observation_time')}`；"
        "中途暂停/重开/阶段简报只看已处理天数，不预知后续日期。",
        f"- 预算：使用 {metrics['budget_used_total']} / 承诺 {metrics['budget_committed_total']} / "
        f"保留未决 {metrics['budget_reserved_pending_total']} 次尝试；剩余 {metrics['budget_remaining_total']}。",
        "",
        "## 做成了什么",
        "",
        f"- 有效职责 {metrics['total_valid_duties']} 项；按期可用完成 {metrics['on_time_completed']} 项，"
        f"逾期补做 {metrics['late_completed']} 项，未决 {metrics['unresolved_count']} 项。",
        f"- 关键承诺 {metrics['critical_total']} 项：按期 {metrics['critical_on_time']}，"
        f"逾期完成 {metrics['critical_late']}，未决 {metrics['critical_unfinished']}。",
    ]
    items_view = report.get("items") or metrics.get("items") or {}
    for iid, item in items_view.items():
        decision = item.get("decision") or {}
        if item.get("usable"):
            lines.append(
                f"- `{iid}`：{item.get('completed_day')} 完成，原判断 "
                f"`{(item.get('prior') or {}).get('judgment')}` → `{decision.get('adopted_judgment')}`，"
                f"增幅 `{decision.get('adopted_ratio_pct')}%`；"
                f"{'按期' if item.get('on_time') else '逾期补做'}。"
            )
        else:
            lines.append(
                f"- `{iid}`：未形成可用完成（状态 `{item.get('status')}`，原因："
                f"{'；'.join(item.get('gaps') or []) or '预算/容量未选中'}）。"
            )
    lines += [
        "",
        "## 改了什么判断",
        "",
    ]
    changed = []
    confirmed = []
    for iid, item in items_view.items():
        decision = item.get("decision") or {}
        if not item.get("usable"):
            continue
        prior_j = (item.get("prior") or {}).get("judgment")
        new_j = decision.get("adopted_judgment")
        if prior_j != new_j:
            changed.append(f"`{iid}`: {prior_j} → {new_j}")
        else:
            confirmed.append(f"`{iid}`: {new_j}（未改变）")
    lines.append("- 改变：" + ("；".join(changed) if changed else "无"))
    lines.append("- 确认未变：" + ("；".join(confirmed) if confirmed else "无"))
    lines += [
        "",
        "## 耗费与质量",
        "",
        f"- 预算每日上限 {report.get('budget', {}).get('limits', {}).get('daily_attempts', 4)}、总上限 "
        f"{report.get('budget', {}).get('limits', {}).get('total_attempts', 10)}；每项须 "
        f"{report.get('budget', {}).get('limits', {}).get('attempts_per_review', 2)} 次尝试，未拆单。",
        f"- 管理决策 {metrics['management_decisions']} 次，未占用核查尝试额度。",
        f"- 既有会话管理决定：{metrics.get('existing_session_management_decisions', 0)} 次"
        f"（成本/模型用量：{metrics.get('existing_session_management_cost', 'not_applicable')}）；"
        f"本地答题模型调用 {metrics.get('local_answer_model_calls', 0)} 次；"
        f"本地核查尝试 {metrics['budget_used_total']} 次；本地 E05 执行耗时 "
        f"{metrics.get('local_elapsed_ms_total', 0)} ms（计划模式无 Takt 实际耗时）。",
        f"- 错误更新（独立复算）：{metrics['wrong_updates']}；重复执行：{metrics['duplicate_executions']}；"
        f"未决最长等待：{metrics['max_waiting_hours_unresolved']} 小时"
        f"（{metrics.get('max_waiting_item_unresolved') or '无'}）。",
        "",
        "## 风险与下一步",
        "",
        f"- 关键逾期/未决 {metrics['critical_overdue']} 项；剩余额度 {metrics['budget_remaining_total']} 次，"
        "不借新预算，未决保留到下一周期并记录复查条件。",
        f"- 已发生人工介入：{metrics['owner_interventions']} 次；"
        f"是否需要所有者介入：{'是' if metrics['owner_intervention_required'] else '否'}。"
        f"{metrics.get('owner_intervention_note', '')}",
        f"- 下一次复查条件：{report.get('next_review_condition')}",
        "",
        "## 边界",
        "",
        "- 本地确定性 E05 核查，真实模型调用 0 次、模型 token 不适用；只说明本试验流程与证据，不构成投资建议。",
        "- 合成对照金额只用于虚拟主体，不归给任何真实企业；w42 复用 E05 同一原件与更正摘要。",
    ]
    if report.get("gaps"):
        lines.append("- 运行缺口：" + "；".join(report["gaps"]))
    lines.append("")
    return "\n".join(lines)
