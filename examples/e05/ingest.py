#!/usr/bin/env python3
"""R9 offline sealed-response ingestion, replay checks and shared-initial accounting.

Verifies sealed independent responses role by role against the public
delegation, replays local deterministic answers, records artifact/input
hashes, separates Takt-measured usage from simulated/tool/dev receipts, and
counts shared initial attempts once. Controlled fixtures are regression inputs;
no official answer is embedded in this tool.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path
from typing import Any

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import team_model  # noqa: E402

INGEST_SCHEMA = "r9-ingestion-report-v1"
TAKT_TRUSTED_USAGE_SOURCES = {"takt_runner", "claude-code-cli", "takt_usage"}
NON_TAKT_RESPONSE_SOURCES = {"simulated", "tool_interaction", "dev_session", "model_self_report"}
TAKT_RESPONSE_SOURCES = {"local_takt", "takt_runner", "claude-code-cli"}


def write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f".tmp.{os.getpid()}")
    with temporary.open("w", encoding="utf-8") as handle:
        handle.write(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def resolve_inside(base: Path, relative: str) -> Path | None:
    if not isinstance(relative, str) or not relative or relative.startswith("/"):
        return None
    candidate = (base / relative).resolve()
    root = base.resolve()
    try:
        candidate.relative_to(root)
    except ValueError:
        return None
    return candidate


def response_map(sealed: dict[str, Any]) -> tuple[dict[str, list[dict[str, Any]]], list[str]]:
    gaps: list[str] = []
    by_role: dict[str, list[dict[str, Any]]] = {}
    raw = sealed.get("responses")
    if not isinstance(raw, list):
        return {}, ["sealed_responses_missing"]
    for index, item in enumerate(raw):
        if not isinstance(item, dict):
            gaps.append(f"invalid_response_entry:{index}")
            continue
        role = str(item.get("role") or "")
        if not role:
            gaps.append(f"missing_role:{index}")
            continue
        by_role.setdefault(role, []).append(item)
    return by_role, gaps


REPLAY_KEYS = ("judgment", "ratio_pct", "base_amount", "current_amount",
               "base_citation", "current_citation", "citations", "missing_evidence")


def verify_response(index: int, response: dict[str, Any], delegation: dict[str, Any],
                    sealed_dir: Path, expected_roles: list[str],
                    reference_bundle: dict[str, Any], sha_delegation: str,
                    public_sha: str, appointment: dict[str, str],
                    seen_attempts: set[str]) -> dict[str, Any]:
    gaps: list[str] = []
    role = str(response.get("role") or "")
    member = str(response.get("member_id") or "")
    attempt_id = str(response.get("attempt_id") or "")
    source = str(response.get("source") or "")
    result: dict[str, Any] = {
        "index": index,
        "role": role,
        "member_id": member,
        "attempt_id": attempt_id,
        "response_source": source,
        "source_class": ("takt" if source in TAKT_RESPONSE_SOURCES else
                         "controlled_fixture" if source in ("controlled_fixture", "fixture") else
                         "not_takt_measured"),
        "gaps": gaps,
        "replay_status": "not_run",
        "execution_binding": {},
    }
    if role not in expected_roles:
        gaps.append(f"unexpected_role:{role}")
    if not attempt_id:
        gaps.append(f"missing_attempt_id:{role or index}")
    elif attempt_id in seen_attempts:
        gaps.append(f"duplicate_attempt:{attempt_id}")
    else:
        seen_attempts.add(attempt_id)
    expected_member = appointment.get(role)
    if expected_member and expected_member != member:
        gaps.append(f"member_role_mismatch:{role}:{expected_member}!={member}")
    if source in NON_TAKT_RESPONSE_SOURCES:
        gaps.append(f"response_not_takt_execution:{role}:{source}")
    if source in TAKT_RESPONSE_SOURCES:
        for field in ("flow_id", "job_id", "lease_id"):
            if not response.get(field):
                gaps.append(f"takt_attempt_binding_missing:{role}:{field}")
        result["execution_binding"] = {
            "flow_id": response.get("flow_id"),
            "job_id": response.get("job_id"),
            "lease_id": response.get("lease_id"),
            "runner_id": response.get("runner_id"),
        }
    if sealed_delegation_mismatch(delegation, response):
        gaps.append(f"response_delegation_mismatch:{role}")
    if response.get("input_sha256") != public_sha:
        gaps.append(f"response_input_hash_mismatch:{role}")
    if response.get("job_id") and response.get("lease_id"):
        expected_attempt = f"{response.get('job_id')}:{response.get('lease_id')}"
        if attempt_id != expected_attempt:
            gaps.append(f"attempt_id_binding_mismatch:{role}")
    if response.get("status") != "ok":
        gaps.append(f"attempt_not_ok:{role}:{response.get('status')}")
        return result
    # Prompt integrity when a sealed prompt path is supplied.
    prompt_rel = response.get("prompt_path")
    if prompt_rel:
        prompt_path = resolve_inside(sealed_dir, str(prompt_rel))
        if prompt_path is None or not prompt_path.is_file():
            gaps.append(f"sealed_prompt_missing:{role}")
        elif sha256_bytes(prompt_path.read_bytes()) != response.get("prompt_sha256"):
            gaps.append(f"sealed_prompt_changed:{role}")
    # Artifact hash and output consistency.
    artifact_rel = response.get("artifact_path")
    artifact_path = resolve_inside(sealed_dir, str(artifact_rel or ""))
    artifact_output: Any = None
    if artifact_path is None or not artifact_path.is_file():
        gaps.append(f"artifact_missing:{role}")
    else:
        raw = artifact_path.read_bytes()
        if sha256_bytes(raw) != response.get("artifact_sha256"):
            gaps.append(f"artifact_hash_mismatch:{role}")
        try:
            artifact_output = json.loads(raw.decode("utf-8"))
        except Exception:
            gaps.append(f"artifact_invalid_json:{role}")
    inline_output = response.get("output")
    if isinstance(inline_output, dict) and isinstance(artifact_output, dict):
        if team_model.canonical(inline_output) != team_model.canonical(artifact_output):
            gaps.append(f"artifact_output_mismatch:{role}")
    output = artifact_output if isinstance(artifact_output, dict) else inline_output
    if not isinstance(output, dict):
        gaps.append(f"output_missing:{role}")
        return result
    result["output"] = output
    # Offline replay for the two fixed R9 roles.
    if role in ("analyst", "reviewer"):
        packet = team_model.packet_for_role(delegation, role, member)
        replayed = team_model.answer_for_packet(packet)
        result["replay"] = {
            "judgment": replayed.get("judgment"),
            "ratio_pct": replayed.get("ratio_pct"),
            "base_amount": replayed.get("base_amount"),
            "current_amount": replayed.get("current_amount"),
            "citations": replayed.get("citations"),
            "missing_evidence": replayed.get("missing_evidence"),
        }
        differences = [key for key in REPLAY_KEYS
                       if team_model.canonical(output.get(key)) != team_model.canonical(replayed.get(key))]
        if differences:
            result["replay_status"] = "mismatch"
            gaps.append(f"replay_mismatch:{role}:" + ",".join(differences))
        else:
            result["replay_status"] = "matched"
        # Evidence/reference validation (missing amounts/citations/threshold).
        reference = reference_bundle.get("reference")
        if isinstance(reference, dict) and reference.get("judgment") != "insufficient":
            for reason in team_model.validate_answer_against_reference(output, packet, reference):
                gaps.append(f"evidence_invalid:{role}:{reason}")
        elif reference_bundle.get("agree") and isinstance(reference, dict):
            result["source_gaps"] = [f"source_missing_evidence:{x}"
                                     for x in reference.get("missing_evidence", [])]
            gaps.extend(result["source_gaps"])
        elif not reference_bundle.get("agree"):
            gaps.append("source_parser_disagreement")
    else:
        result["replay_status"] = "not_applicable_role"
    missing = output.get("missing_evidence") if isinstance(output.get("missing_evidence"), list) else []
    result["output_missing_evidence"] = missing
    if missing:
        result["gaps"] = list(dict.fromkeys(gaps + [f"output_missing_evidence:{role}:{x}" for x in missing]))
    # Worker binding fields when present.
    if output.get("worker_job_id") and response.get("job_id") and output.get("worker_job_id") != response.get("job_id"):
        gaps.append(f"worker_job_binding_mismatch:{role}")
    if output.get("worker_lease_id") and response.get("lease_id") and output.get("worker_lease_id") != response.get("lease_id"):
        gaps.append(f"worker_lease_binding_mismatch:{role}")
    return result


def sealed_delegation_mismatch(delegation: dict[str, Any], response: dict[str, Any]) -> bool:
    work_id = sealed_work_id = response.get("work_id")
    if work_id is None:
        return False
    return str(work_id) != str(delegation.get("work_id"))


def normalize_controller_usage(records: Any, gaps: list[str]) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Parse caller-supplied usage declarations; they never become verified Takt measurements."""
    if records is None:
        return {}, {}
    items: list[Any]
    if isinstance(records, dict):
        if isinstance(records.get("records"), list):
            items = records["records"]
        elif isinstance(records.get("attempts"), list):
            items = records["attempts"]
        else:
            items = []
            for key, value in records.items():
                if isinstance(value, dict):
                    item = dict(value)
                    item.setdefault("attempt_id", key)
                    items.append(item)
    elif isinstance(records, list):
        items = records
    else:
        gaps.append("controller_usage_invalid_format")
        return {}, {}
    normalized: dict[str, dict[str, Any]] = {}
    declarations: dict[str, dict[str, Any]] = {}
    conflicted: set[str] = set()
    for index, item in enumerate(items):
        if not isinstance(item, dict):
            gaps.append(f"controller_usage_invalid_record:{index}")
            continue
        attempt_id = str(item.get("attempt_id") or "")
        if not attempt_id:
            job_id = str(item.get("job_id") or "")
            lease_id = str(item.get("lease_id") or "")
            if job_id and lease_id:
                attempt_id = f"{job_id}:{lease_id}"
        if not attempt_id:
            gaps.append(f"controller_usage_missing_attempt:{index}")
            continue
        declaration = {
            "attempt_id": attempt_id,
            "origin": item.get("origin"),
            "source": item.get("source"),
            "unit": item.get("unit"),
            "measure": item.get("measure"),
            "total": item.get("total"),
            "event_id": item.get("event_id"),
            "job_id": item.get("job_id"),
            "lease_id": item.get("lease_id"),
            "runner_id": item.get("runner_id"),
            "work_id": item.get("work_id"),
            "status": "declaration",
            "validation_gaps": [],
        }
        if item.get("origin") != "takt_controller_usage_query":
            gaps.append(f"controller_usage_untrusted_origin:{attempt_id}")
            declaration["validation_gaps"].append("untrusted_origin")
            declaration["status"] = "invalid_declaration"
            declarations[attempt_id + f"#{index}"] = declaration
            continue
        missing_fields = [field for field in
                          ("job_id", "lease_id", "runner_id", "unit", "measure", "event_id")
                          if not isinstance(item.get(field), str) or not item.get(field)]
        if missing_fields:
            gaps.append(f"controller_usage_incomplete:{attempt_id}:" + ",".join(missing_fields))
            declaration["validation_gaps"].extend("incomplete:" + field for field in missing_fields)
            declaration["status"] = "incomplete_declaration"
            declarations[attempt_id + f"#{index}"] = declaration
            continue
        if attempt_id in conflicted:
            declaration["validation_gaps"].append("conflicting_duplicate")
            declaration["status"] = "conflicting_declaration"
            declarations[attempt_id + f"#{index}"] = declaration
            continue
        if attempt_id in normalized:
            if team_model.canonical(normalized[attempt_id]) == team_model.canonical(item):
                declaration["status"] = "duplicate_declaration"
                declarations[attempt_id + f"#{index}"] = declaration
            else:
                gaps.append(f"controller_usage_conflict:{attempt_id}")
                conflicted.add(attempt_id)
                normalized.pop(attempt_id, None)
                if attempt_id in declarations:
                    declarations[attempt_id]["status"] = "conflicting_declaration"
                    declarations[attempt_id]["validation_gaps"].append("conflicting_duplicate")
                declaration["status"] = "conflicting_declaration"
                declaration["validation_gaps"].append("conflicting_duplicate")
                declarations[attempt_id + f"#{index}"] = declaration
            continue
        normalized[attempt_id] = item
        declarations[attempt_id] = declaration
    return normalized, declarations


def account_usage(sealed: dict[str, Any], responses: list[dict[str, Any]],
                  gaps: list[str],
                  controller_usage: Any = None) -> dict[str, Any]:
    controller_records, declaration_report = normalize_controller_usage(controller_usage, gaps)
    embedded: dict[str, list[tuple[str, Any]]] = {}
    response_by_attempt: dict[str, dict[str, Any]] = {}
    roles_by_attempt: dict[str, list[str]] = {}
    referenced_initials: dict[str, list[str]] = {}
    for response in responses:
        role = str(response.get("role") or "")
        attempt_id = str(response.get("attempt_id") or "")
        if attempt_id:
            roles_by_attempt.setdefault(attempt_id, []).append(role)
            response_by_attempt[attempt_id] = response
            receipt = response.get("receipt")
            if receipt is not None:
                embedded.setdefault(attempt_id, []).append(("response:" + role, receipt))
        initials = response.get("consumed_initial_attempts") or response.get("shared_initial_attempts") or []
        if isinstance(initials, list):
            for item in initials:
                init_id = str(item.get("attempt_id") if isinstance(item, dict) else item)
                if init_id:
                    referenced_initials.setdefault(init_id, []).append(role)
                    roles_by_attempt.setdefault(init_id, []).append(role)
                    if isinstance(item, dict) and item.get("receipt") is not None:
                        embedded.setdefault(init_id, []).append(("consumed:" + role, item["receipt"]))
    shared_ids = sorted(aid for aid, roles in referenced_initials.items() if len(set(roles)) > 1)
    all_attempt_ids = set(embedded) | set(roles_by_attempt)
    # Caller-supplied declarations must correspond to an actual sealed attempt/initial.
    for attempt_id in sorted(controller_records):
        if attempt_id not in all_attempt_ids:
            gaps.append(f"controller_usage_unmatched_attempt:{attempt_id}")
            if attempt_id in declaration_report:
                declaration_report[attempt_id]["status"] = "unmatched_declaration"
                declaration_report[attempt_id]["validation_gaps"].append("no_sealed_attempt")
    attributable_declared: dict[str, int] = {}
    partial: dict[str, int] = {}
    local_not_billed: list[str] = []
    unknown_ids: list[str] = []
    missing_receipt_ids: list[str] = []
    self_reported_usage: list[dict[str, Any]] = []
    non_takt_excluded: list[dict[str, Any]] = []
    receipts_summary: dict[str, Any] = {}
    for attempt_id in sorted(all_attempt_ids | set(controller_records)):
        entries = embedded.get(attempt_id, [])
        unique_receipts: list[Any] = []
        seen_canonical: set[str] = set()
        embedded_conflict = False
        for _, receipt in entries:
            serialized = team_model.canonical(receipt)
            if serialized not in seen_canonical:
                if unique_receipts:
                    embedded_conflict = True
                seen_canonical.add(serialized)
                unique_receipts.append(receipt)
        if embedded_conflict:
            gaps.append(f"receipt_conflict:{attempt_id}")
        receipt = unique_receipts[0] if len(unique_receipts) == 1 else None
        source = str(receipt.get("source") or "") if isinstance(receipt, dict) else ""
        measure = str(receipt.get("measure") or "") if isinstance(receipt, dict) else ""
        total = receipt.get("total") if isinstance(receipt, dict) else None
        controller_record = controller_records.get(attempt_id) if attempt_id in all_attempt_ids else None
        status = "unknown"
        declared = 0
        if controller_record is not None:
            bound_ok = True
            own_response = response_by_attempt.get(attempt_id)
            if own_response:
                for sealed_field in ("job_id", "lease_id", "runner_id"):
                    sealed_value = own_response.get(sealed_field)
                    if sealed_value and controller_record.get(sealed_field) != sealed_value:
                        gaps.append(f"controller_usage_binding_mismatch:{attempt_id}:{sealed_field}")
                        bound_ok = False
            work_id = str(sealed.get("work_id") or "")
            if controller_record.get("work_id") and str(controller_record.get("work_id")) != work_id:
                gaps.append(f"controller_usage_work_mismatch:{attempt_id}")
                bound_ok = False
            if str(controller_record.get("unit") or "") != "tokens":
                gaps.append(f"controller_usage_unit_mismatch:{attempt_id}:{controller_record.get('unit') or 'missing'}")
                bound_ok = False
            current_measure = str(controller_record.get("measure") or "")
            current_total = controller_record.get("total")
            if isinstance(receipt, dict):
                if source in ("local_deterministic", "not_applicable") or measure == "not_applicable":
                    gaps.append(f"usage_declaration_conflicts_with_local_receipt:{attempt_id}")
                    bound_ok = False
                elif receipt.get("total") is not None and receipt.get("total") != current_total:
                    gaps.append(f"receipt_controller_mismatch:{attempt_id}")
                    bound_ok = False
                if receipt.get("unit") not in (None, "tokens"):
                    gaps.append(f"receipt_controller_unit_mismatch:{attempt_id}")
                    bound_ok = False
            if not bound_ok:
                status = "declaration_unverified_or_conflict"
                unknown_ids.append(attempt_id)
            elif current_measure == "measured" and isinstance(current_total, int) and not isinstance(current_total, bool) and current_total >= 0:
                # Attributable declaration only; never promoted to verified Takt measurement offline.
                attributable_declared[attempt_id] = current_total
                declared = current_total
                status = "attributable_unverified_declaration"
            elif current_measure == "partial" and isinstance(current_total, int) and not isinstance(current_total, bool) and current_total >= 0:
                partial[attempt_id] = current_total
                status = "attributable_unverified_partial"
                gaps.append(f"partial_usage:{attempt_id}")
            else:
                gaps.append(f"controller_usage_unknown:{attempt_id}:{current_measure or 'missing'}")
                status = "declaration_unknown"
                unknown_ids.append(attempt_id)
        elif embedded_conflict:
            status = "conflict"
            unknown_ids.append(attempt_id)
        elif not isinstance(receipt, dict):
            status = "missing_receipt"
            missing_receipt_ids.append(attempt_id)
            unknown_ids.append(attempt_id)
            gaps.append(f"missing_receipt:{attempt_id}" if attempt_id in response_by_attempt
                        else f"missing_initial_receipt:{attempt_id}")
        elif source in ("local_deterministic", "not_applicable") and total is None and measure in ("not_applicable", "unknown", ""):
            status = "local_not_applicable"
            local_not_billed.append(attempt_id)
        else:
            claim = {
                "attempt_id": attempt_id, "source": source, "measure": measure,
                "total": total, "unit": receipt.get("unit"),
                "note": "sealed-file self-reported receipt; no matched controller usage declaration; excluded from both verified and attributable totals",
            }
            self_reported_usage.append(claim)
            if source in ("local_deterministic", "local_takt", "not_applicable"):
                status = "local_claim_invalid"
                gaps.append(f"local_receipt_has_token_total:{attempt_id}")
            else:
                status = "self_reported_unverified"
                gaps.append(f"usage_claim_unverified:{attempt_id}:{source or 'unknown_source'}")
                if source in NON_TAKT_RESPONSE_SOURCES or source == "controlled_fixture":
                    non_takt_excluded.append(claim)
                    gaps.append(f"usage_not_takt_measured:{attempt_id}:{source}")
            unknown_ids.append(attempt_id)
        if attempt_id in declaration_report:
            declaration_report[attempt_id]["usage_status"] = status
        receipts_summary[attempt_id] = {
            "embedded_receipt": receipt,
            "controller_declaration": controller_record,
            "source": source,
            "measure": measure,
            "total": total,
            "status": status,
            "attributable_declared_tokens": declared,
            "referenced_by_roles": sorted(set(roles_by_attempt.get(attempt_id, []))),
            "is_shared_initial": attempt_id in shared_ids,
        }
    role_attribution: dict[str, Any] = {}
    for response in responses:
        role = str(response.get("role") or "")
        own = str(response.get("attempt_id") or "")
        initials = response.get("consumed_initial_attempts") or response.get("shared_initial_attempts") or []
        init_ids = []
        if isinstance(initials, list):
            for item in initials:
                init_id = str(item.get("attempt_id") if isinstance(item, dict) else item)
                if init_id:
                    init_ids.append(init_id)
        attributed_ids = [own] + init_ids
        tokens = sum(receipts_summary.get(aid, {}).get("attributable_declared_tokens", 0)
                     for aid in dict.fromkeys(attributed_ids))
        role_attribution.setdefault(role, {
            "attempt_ids": sorted(dict.fromkeys(attributed_ids)),
            "attributed_unverified_declared_tokens": 0,
        })
        role_attribution[role]["attributed_unverified_declared_tokens"] += tokens
    declared_total = sum(attributable_declared.values())
    total_attributed = sum(item["attributed_unverified_declared_tokens"]
                           for item in role_attribution.values())
    shared_declared = sum(attributable_declared.get(aid, 0) for aid in shared_ids)
    return {
        # No offline file can be promoted to verified Takt measurement.
        "takt_measured_status": "unverified",
        "takt_measured_tokens": None,
        "verified_takt_measured_attempt_ids": [],
        "verified_takt_measured_note": "offline import has no independent online controller usage query; file declarations are not verified Takt measurements",
        "imported_declaration_status": (
            "attributable_unverified_declaration" if attributable_declared else
            "declarations_present_not_attributable" if declaration_report else "none"),
        "imported_declaration_tokens": declared_total if attributable_declared else None,
        "imported_declarations": declaration_report,
        "unique_attempt_ids": sorted(all_attempt_ids | set(controller_records)),
        "shared_initial_attempt_ids": shared_ids,
        "shared_initial_referenced_roles": {aid: sorted(set(referenced_initials[aid])) for aid in shared_ids},
        "shared_initial_unverified_declared_tokens": shared_declared,
        "takt_partial_lower_bound_tokens": sum(partial.values()),
        "role_attributed_unverified_declared_tokens": role_attribution,
        "attributed_declared_tokens_sum_before_dedup": total_attributed,
        "deduplicated_shared_declared_tokens": max(0, total_attributed - declared_total) if attributable_declared else None,
        "local_not_billed_attempt_ids": sorted(local_not_billed),
        "self_reported_usage": self_reported_usage,
        "non_takt_usage_excluded": non_takt_excluded,
        "missing_receipt_attempt_ids": sorted(missing_receipt_ids),
        "unknown_usage_attempt_ids": sorted(set(unknown_ids)),
        "attempt_receipts_summary": receipts_summary,
    }

def verify_ingestion(delegation_path: Path, sealed_path: Path,
                     out_dir: Path, controller_usage: Any = None) -> dict[str, Any]:
    if out_dir.exists():
        raise ValueError(f"refusing existing output directory: {out_dir}")
    delegation_raw = delegation_path.read_bytes()
    delegation = json.loads(delegation_raw.decode("utf-8"))
    if not isinstance(delegation, dict):
        raise ValueError("delegation must be object")
    sealed_dir = sealed_path.parent.resolve()
    sealed = json.loads(sealed_path.read_text(encoding="utf-8"))
    if not isinstance(sealed, dict):
        raise ValueError("sealed file must be object")
    gaps: list[str] = []
    if sealed.get("schema") != "r9-sealed-responses-v1":
        gaps.append("invalid_sealed_schema")
    delegation_sha = sha256_bytes(delegation_raw)
    public_sha = team_model.public_input_sha256(delegation)
    if sealed.get("delegation_sha256") and sealed.get("delegation_sha256") != delegation_sha:
        gaps.append("sealed_delegation_hash_mismatch")
    if sealed.get("public_input_sha256") and sealed.get("public_input_sha256") != public_sha:
        gaps.append("sealed_public_input_hash_mismatch")
    work_id = delegation.get("work_id")
    expected_input_version = f"{work_id}:{public_sha[:12]}"
    if sealed.get("input_version") != expected_input_version:
        gaps.append("input_version_mismatch")
    if sealed.get("work_id") and sealed.get("work_id") != work_id:
        gaps.append("sealed_work_id_mismatch")
    by_role, map_gaps = response_map(sealed)
    gaps.extend(map_gaps)
    appointments = {
        role: str((delegation.get("appointments") or {}).get(role) or "")
        for role in ("lead", "analyst", "reviewer")
    } if isinstance(delegation.get("appointments"), dict) else {}
    expected_roles = sealed.get("expected_roles")
    if not isinstance(expected_roles, list) or not expected_roles:
        expected_roles = [r for r in ("analyst", "reviewer") if r in appointments and appointments[r]]
        if not expected_roles:
            expected_roles = sorted(by_role)
    expected_roles = [str(r) for r in expected_roles]
    for role in expected_roles:
        count = len(by_role.get(role, []))
        if count == 0:
            gaps.append(f"missing_role:{role}")
        elif count > 1:
            gaps.append(f"duplicate_role:{role}:{count}")
    responses: list[dict[str, Any]] = []
    for role in sorted(by_role):
        for row in by_role[role]:
            responses.append(row)
    reference_bundle = team_model.reference_evidence(delegation)
    if not reference_bundle.get("agree"):
        gaps.extend(reference_bundle.get("gaps", []))
    seen_attempts: set[str] = set()
    verified: list[dict[str, Any]] = []
    for index, response in enumerate(responses):
        verified.append(verify_response(index, response, delegation, sealed_dir,
                                        expected_roles, reference_bundle,
                                        delegation_sha, public_sha,
                                        appointments, seen_attempts))
        gaps.extend(verified[-1].get("gaps", []))
    usage = account_usage(sealed, responses, gaps, controller_usage)
    gaps = sorted(dict.fromkeys(gaps))
    verified_by_role: dict[str, list[dict[str, Any]]] = {}
    for item in verified:
        verified_by_role.setdefault(item["role"], []).append({
            "index": item["index"],
            "member_id": item["member_id"],
            "attempt_id": item["attempt_id"],
            "response_source": item["response_source"],
            "source_class": item["source_class"],
            "replay_status": item["replay_status"],
            "replay": item.get("replay"),
            "output_missing_evidence": item.get("output_missing_evidence", []),
            "evidence_gaps": sorted(item.get("gaps", [])),
            "execution_binding": item.get("execution_binding", {}),
        })
    report = {
        "schema": INGEST_SCHEMA,
        "ok": len(gaps) == 0,
        "work_id": work_id,
        "input_version": f"{work_id}:{public_sha[:12]}",
        "delegation_sha256": delegation_sha,
        "public_input_sha256": public_sha,
        "sealed_path": str(sealed_path),
        "sealed_sha256": sha256_bytes(sealed_path.read_bytes()),
        "expected_roles": expected_roles,
        "roles": verified_by_role,
        "missing_evidence": gaps,
        "gaps": gaps,
        "source_separation": {
            "takt_measured_usage_sources": sorted(TAKT_TRUSTED_USAGE_SOURCES),
            "non_takt_response_sources": sorted(NON_TAKT_RESPONSE_SOURCES),
            "note": "simulated/tool/dev/self-reported usage is excluded from Takt measured tokens",
        },
        "usage_accounting": usage,
        "offline_replay": {
            "performed": True,
            "method": "recompute from delivered public delegation through independent analyst/reviewer local paths",
        },
        "official_answer_embedded": False,
    }
    out_dir.mkdir(parents=True)
    write_json(out_dir / "ingestion_report.json", report)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="R9 sealed response ingestion and replay")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("verify")
    p.add_argument("--delegation", required=True)
    p.add_argument("--sealed", required=True)
    p.add_argument("--controller-usage", default=None)
    p.add_argument("--out", required=True)
    args = parser.parse_args()
    try:
        controller_usage = None
        if args.controller_usage:
            controller_usage = json.loads(Path(args.controller_usage).read_text(encoding="utf-8"))
        report = verify_ingestion(Path(args.delegation), Path(args.sealed), Path(args.out),
                                  controller_usage)
        print(json.dumps({
            "ok": report["ok"],
            "out": args.out,
            "missing_evidence": report["missing_evidence"],
            "takt_measured_tokens": report["usage_accounting"]["takt_measured_tokens"],
            "shared_initial_attempt_ids": report["usage_accounting"]["shared_initial_attempt_ids"],
        }, ensure_ascii=False, sort_keys=True))
        return 0 if report["ok"] else 1
    except Exception as error:
        print(json.dumps({"ok": False, "error": f"{type(error).__name__}: {error}"},
                         ensure_ascii=False))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
