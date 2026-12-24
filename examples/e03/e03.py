#!/usr/bin/env python3
"""E03 offline collaboration experiment (Python 3 standard library only).

The runner reads only public tasks/config and writes sealed deliveries and
trajectories. Scoring is a separate process over the sealed run plus an
external answers file. Workers never receive answers, task strata or future
materials.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.parse
from fractions import Fraction
from pathlib import Path
from typing import Any

E03_VERSION = "e03-v1"
SCORING_VERSION = "r7-score-v1"
JUDGMENTS = ("meets", "below", "insufficient")
DOC_TYPES = ("original", "correction", "repost", "side_info")
DEFAULT_GROUPS = ["A", "B", "C", "D"]


def die(message: str, code: int = 2) -> None:
    print(json.dumps({"ok": False, "error": message}, ensure_ascii=False))
    raise SystemExit(code)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    return sha256_bytes(path.read_bytes())


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8")


def write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")


def read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:  # pragma: no cover - error path
        raise ValueError(f"cannot read JSON {path}: {exc}") from exc


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not path.exists():
        return rows
    for index, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        try:
            rows.append(json.loads(line))
        except Exception as exc:
            raise ValueError(f"invalid JSONL {path}:{index}: {exc}") from exc
    return rows


def parse_number(value: Any) -> Fraction:
    if isinstance(value, bool) or value is None:
        raise ValueError("not a number")
    if isinstance(value, (int, float)):
        return Fraction(str(value))
    if isinstance(value, str):
        return Fraction(value.strip())
    raise ValueError("not a number")


def format_ratio(value: Fraction) -> str:
    if value.denominator == 1:
        return str(value.numerator)
    # Exact decimal when finite; otherwise ten decimal digits trimmed.
    sign = "-" if value < 0 else ""
    value = abs(value)
    integer, remainder = divmod(value.numerator, value.denominator)
    digits = ""
    while remainder and len(digits) < 10:
        remainder *= 10
        digit, remainder = divmod(remainder, value.denominator)
        digits += str(digit)
    return sign + str(integer) + (("." + digits) if digits else "")


def parse_args_json() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="E03 offline collaboration experiment")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("validate-pack")
    p.add_argument("--pack", required=True)

    p = sub.add_parser("run")
    p.add_argument("--pack", required=True)
    p.add_argument("--out", required=True)

    p = sub.add_parser("score")
    p.add_argument("--run", required=True)
    p.add_argument("--answers", required=True)
    p.add_argument("--out", required=True)

    p = sub.add_parser("replay")
    p.add_argument("--run", required=True)
    p.add_argument("--out", required=True)

    p = sub.add_parser("r6-handoff")
    p.add_argument("--continuity-bin", required=True)
    p.add_argument("--root", required=True)
    p.add_argument("--out", required=True)

    p = sub.add_parser("fault-tests")
    p.add_argument("--out", required=True)
    return parser


# ---------------------------------------------------------------------------
# Public delivery construction and reference solver

def build_delivery(task: dict[str, Any]) -> dict[str, Any]:
    as_of = int(task["as_of_ms"])
    materials = []
    for material in task.get("materials", []):
        copy = json.loads(json.dumps(material, ensure_ascii=False))
        if int(copy.get("available_at_ms", 0)) <= as_of:
            materials.append(copy)
    materials.sort(key=lambda m: (int(m["available_at_ms"]), str(m["material_id"])))
    delivery = {
        "task_id": task["task_id"],
        "event_id": task["event_id"],
        "as_of_ms": as_of,
        "threshold_pct": task["threshold_pct"],
        "basis": task["basis"],
        "existing_judgment": task["existing_judgment"],
        "prompt_version": task.get("prompt_version", "e03-budget-growth-v1"),
        "materials": materials,
    }
    for key in ("base_period", "current_period"):
        if key in task:
            delivery[key] = task[key]
    return delivery


def _material_snapshot(material: dict[str, Any]) -> str:
    return canonical_json({
        "doc_id": str(material.get("doc_id") or material.get("material_id")),
        "doc_type": material.get("doc_type", "original"),
        "source_id": material.get("source_id", ""),
        "repost_of": material.get("repost_of"),
        "supersedes": material.get("supersedes"),
        "replaces_fields": list(material.get("replaces_fields") or []),
        "values": material.get("values") or {},
    })


def _doc_record(materials: list[dict[str, Any]]) -> tuple[dict[str, dict[str, Any]], dict[str, list[str]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for material in materials:
        doc_id = str(material.get("doc_id") or material.get("material_id"))
        grouped.setdefault(doc_id, []).append(material)
    docs: dict[str, dict[str, Any]] = {}
    duplicate_conflicts: dict[str, list[str]] = {}
    for doc_id, entries in grouped.items():
        entries = sorted(entries, key=lambda m: (int(m.get("available_at_ms", 0)), str(m.get("material_id"))))
        first = entries[0]
        snapshots = {_material_snapshot(m) for m in entries}
        if len(snapshots) > 1:
            duplicate_conflicts[doc_id] = sorted(str(m.get("material_id")) for m in entries)
        record = json.loads(json.dumps(first, ensure_ascii=False))
        record["doc_id"] = doc_id
        record["doc_type"] = str(record.get("doc_type", "original"))
        record["source_id"] = str(record.get("source_id") or doc_id)
        record["repost_of"] = record.get("repost_of")
        record["supersedes"] = record.get("supersedes")
        record["replaces_fields"] = list(record.get("replaces_fields") or [])
        record["values"] = dict(record.get("values") or {})
        record["material_ids"] = sorted(str(m.get("material_id")) for m in entries)
        record["available_at_ms"] = min(int(m.get("available_at_ms", 0)) for m in entries)
        docs[doc_id] = record
    return docs, duplicate_conflicts


def _normalized_value(value: Any) -> str:
    return canonical_json(value)


def _resolve_original(doc: dict[str, Any], corrections: list[dict[str, Any]],
                      apply_corrections: bool, detect_conflicts: bool) -> dict[str, Any]:
    values = dict(doc["values"])
    used = [doc["doc_id"]]
    replaced: dict[str, Any] = {}
    conflict = False
    conflict_docs: list[str] = []
    if apply_corrections:
        applicable = [c for c in corrections if c.get("supersedes") == doc["doc_id"]]
        applicable.sort(key=lambda c: (c["available_at_ms"], c["doc_id"]))
        for correction in applicable:
            fields = correction.get("replaces_fields") or list(correction["values"].keys())
            applied = False
            for field in fields:
                if field not in correction["values"]:
                    continue
                new_value = correction["values"][field]
                if field in replaced and _normalized_value(replaced[field]) != _normalized_value(new_value):
                    conflict = True
                    conflict_docs.append(correction["doc_id"])
                    if not detect_conflicts:
                        continue
                replaced[field] = new_value
                values[field] = new_value
                applied = True
            if applied and correction["doc_id"] not in used:
                used.append(correction["doc_id"])
    return {"values": values, "docs": used, "conflict": conflict,
            "conflict_docs": sorted(set(conflict_docs))}


def _classify_values(values: dict[str, Any], required_basis: str) -> tuple[Any, list[str]]:
    if "base_basis" in values or "current_basis" in values:
        base_basis = values.get("base_basis", values.get("basis"))
        current_basis = values.get("current_basis", values.get("basis"))
        if base_basis is not None and current_basis is not None and base_basis != current_basis:
            return "incomparable_basis", []
        if base_basis is not None and base_basis != required_basis:
            return "basis_mismatch", []
        if current_basis is not None and current_basis != required_basis:
            return "basis_mismatch", []
    elif "basis" in values and values["basis"] != required_basis:
        return "basis_mismatch", []
    if "base" not in values or values["base"] in (None, ""):
        return "missing_base", []
    if "current" not in values or values["current"] in (None, ""):
        return "missing_current", []
    try:
        base = parse_number(values["base"])
        current = parse_number(values["current"])
    except Exception:
        return "invalid_value", []
    if base <= 0:
        return "invalid_base", []
    return {"base": base, "current": current, "values": values}, []


def _incomplete_result(reason: str, docs_used: list[str], basis: str) -> dict[str, Any]:
    return {"judgment": "insufficient", "reason_code": reason,
            "citations": sorted(set(docs_used)), "ratio_pct": None, "basis": basis}


def solve_delivery(delivery: dict[str, Any], policy: dict[str, Any] | None = None,
                   focus_doc_ids: set[str] | None = None) -> dict[str, Any]:
    policy = policy or {}
    slack = int(policy.get("fresh_slack_ms", 0) or 0)
    trace_reposts = bool(policy.get("trace_reposts", True))
    detect_conflicts = bool(policy.get("detect_conflicts", True))
    apply_corrections = bool(policy.get("apply_corrections", True))
    cutoff = int(delivery["as_of_ms"]) - slack
    visible = [m for m in delivery.get("materials", [])
               if int(m.get("available_at_ms", 0)) <= cutoff]
    if focus_doc_ids is not None:
        visible = [m for m in visible
                   if str(m.get("doc_id") or m.get("material_id")) in focus_doc_ids]
    docs, duplicate_conflicts = _doc_record(visible)
    required_basis = delivery["basis"]

    if duplicate_conflicts and detect_conflicts:
        return _incomplete_result("duplicate_document_conflict",
                                  sorted(duplicate_conflicts.keys()), required_basis)

    corrections = [d for d in docs.values() if d["doc_type"] == "correction"]
    originals = [d for d in docs.values() if d["doc_type"] == "original"]
    reposts = [d for d in docs.values() if d["doc_type"] == "repost"]
    original_ids = {d["doc_id"] for d in originals}
    orphan_corrections = [c for c in corrections if c.get("supersedes") not in original_ids]
    correction_conflicts: list[str] = []
    raw_records: list[dict[str, Any]] = []
    problems: list[tuple[str, list[str]]] = []

    for doc in originals:
        resolved = _resolve_original(doc, corrections, apply_corrections, detect_conflicts)
        if resolved["conflict"] and detect_conflicts:
            correction_conflicts.extend(resolved["conflict_docs"] + [doc["doc_id"]])
            continue
        raw_records.append({
            "source_key": doc["source_id"], "kind": "original",
            "values": resolved["values"], "docs": sorted(set(resolved["docs"])),
            "available_at_ms": doc["available_at_ms"], "doc_id": doc["doc_id"],
            "source_id": doc["source_id"],
        })

    repost_conflicts: list[tuple[str, list[str]]] = []
    if trace_reposts:
        repost_groups: dict[str, list[dict[str, Any]]] = {}
        for repost in reposts:
            visited: set[str] = set()
            current = repost
            root_id = None
            root_visible = False
            while current["doc_type"] == "repost" and current["doc_id"] not in visited:
                visited.add(current["doc_id"])
                target = current.get("repost_of")
                if not target:
                    break
                if target in docs:
                    target_doc = docs[target]
                    if target_doc["doc_type"] == "original":
                        root_id = target_doc["doc_id"]
                        root_visible = True
                        break
                    if target_doc["doc_type"] == "repost":
                        current = target_doc
                        continue
                root_id = str(target)
                break
            if root_visible:
                continue
            key = root_id or repost["doc_id"]
            repost_groups.setdefault(key, []).append(repost)
        for root_id, group in repost_groups.items():
            group.sort(key=lambda d: (d["available_at_ms"], d["doc_id"]))
            first = group[0]
            distinct = {_normalized_value((d["values"].get("base"), d["values"].get("current")))
                        for d in group}
            docs_for_group = sorted(d["doc_id"] for d in group)
            if len(distinct) > 1 and detect_conflicts:
                repost_conflicts.append(("conflicting_reposts", docs_for_group))
                continue
            raw_records.append({
                "source_key": "repost:" + root_id, "kind": "repost",
                "values": first["values"], "docs": docs_for_group,
                "available_at_ms": first["available_at_ms"], "doc_id": first["doc_id"],
                "source_id": str(first.get("source_id") or root_id),
            })
    else:
        for repost in reposts:
            raw_records.append({
                "source_key": repost["source_id"], "kind": "repost",
                "values": repost["values"], "docs": [repost["doc_id"]],
                "available_at_ms": repost["available_at_ms"], "doc_id": repost["doc_id"],
                "source_id": repost["source_id"],
            })

    if repost_conflicts:
        reason, docs_used = repost_conflicts[0]
        return _incomplete_result(reason, docs_used, required_basis)
    if correction_conflicts and detect_conflicts:
        return _incomplete_result("conflicting_corrections", correction_conflicts, required_basis)
    if not raw_records and not orphan_corrections:
        return _incomplete_result("missing_comparable_material", [], required_basis)

    # Each original may carry only part of the comparable facts. Validate basis
    # per provided field, then combine same-basis base and current facts across
    # independent originals while retaining field conflict detection.
    field_candidates: list[dict[str, Any]] = []
    for rec in raw_records:
        values = rec["values"]
        base_basis = values.get("base_basis", values.get("basis"))
        current_basis = values.get("current_basis", values.get("basis"))
        if ("base_basis" in values or "current_basis" in values) and \
                base_basis is not None and current_basis is not None and base_basis != current_basis:
            problems.append(("incomparable_basis", rec["docs"]))
            continue
        if "basis" in values and values["basis"] != required_basis:
            problems.append(("basis_mismatch", rec["docs"]))
            continue
        if "base" in values and base_basis is not None and base_basis != required_basis:
            problems.append(("basis_mismatch", rec["docs"]))
            continue
        if "current" in values and current_basis is not None and current_basis != required_basis:
            problems.append(("basis_mismatch", rec["docs"]))
            continue
        cand = {"source_key": rec["source_key"], "docs": rec["docs"],
                "available_at_ms": rec["available_at_ms"], "doc_id": rec["doc_id"]}
        has_field = False
        if "base" in values and values["base"] not in (None, ""):
            try:
                base_value = parse_number(values["base"])
            except Exception:
                problems.append(("invalid_value", rec["docs"]))
                continue
            if base_value <= 0:
                problems.append(("invalid_base", rec["docs"]))
                continue
            cand["base"] = base_value
            has_field = True
        if "current" in values and values["current"] not in (None, ""):
            try:
                current_value = parse_number(values["current"])
            except Exception:
                problems.append(("invalid_value", rec["docs"]))
                continue
            cand["current"] = current_value
            has_field = True
        if has_field:
            field_candidates.append(cand)
        else:
            problems.append(("missing_base", rec["docs"]))
            problems.append(("missing_current", rec["docs"]))

    def choose_field(field: str) -> dict[str, Any]:
        providers = [c for c in field_candidates if field in c]
        if not providers:
            return {"value": None, "docs": [], "conflict": False, "all_docs": []}
        all_docs = sorted({doc for p in providers for doc in p["docs"]})
        # Same source with multiple differing values is a source conflict.
        by_source: dict[str, list[dict[str, Any]]] = {}
        for provider in providers:
            by_source.setdefault(provider["source_key"], []).append(provider)
        source_conflicts: list[list[str]] = []
        chosen_per_source: list[dict[str, Any]] = []
        for _, group in sorted(by_source.items()):
            group.sort(key=lambda p: (p["available_at_ms"], p["doc_id"]))
            distinct = {p[field] for p in group}
            if len(distinct) > 1:
                if detect_conflicts:
                    source_conflicts.append(sorted({d for p in group for d in p["docs"]}))
                    continue
                chosen_per_source.append(group[0])
            else:
                merged = dict(group[0])
                merged["docs"] = sorted({d for p in group for d in p["docs"]})
                chosen_per_source.append(merged)
        if source_conflicts:
            return {"value": None, "docs": [], "conflict": True,
                    "all_docs": sorted({d for g in source_conflicts for d in g})}
        distinct = {p[field] for p in chosen_per_source}
        if len(distinct) > 1:
            if detect_conflicts:
                return {"value": None, "docs": [], "conflict": True, "all_docs": all_docs}
            chosen_per_source.sort(key=lambda p: (p["available_at_ms"], p["doc_id"]))
            chosen_per_source = [chosen_per_source[0]]
        value = chosen_per_source[0][field]
        docs = sorted({d for p in chosen_per_source for d in p["docs"]})
        return {"value": value, "docs": docs, "conflict": False, "all_docs": all_docs}

    base_field = choose_field("base")
    current_field = choose_field("current")
    if base_field["conflict"] or current_field["conflict"]:
        docs_used = sorted(set(base_field.get("all_docs", [])) | set(current_field.get("all_docs", [])))
        return _incomplete_result("conflicting_originals", docs_used, required_basis)

    if base_field["value"] is None or current_field["value"] is None:
        priority = ["incomparable_basis", "basis_mismatch", "missing_base",
                    "invalid_base", "missing_current", "invalid_value",
                    "missing_comparable_material"]
        problem_map: dict[str, list[str]] = {}
        for reason, docs_hint in problems:
            problem_map.setdefault(reason, []).extend(docs_hint)
        if base_field["value"] is None:
            available_docs = current_field.get("docs", [])
            if any(reason == "invalid_base" for reason in problem_map):
                chosen = "invalid_base"
            elif "incomparable_basis" in problem_map:
                chosen = "incomparable_basis"
            elif "basis_mismatch" in problem_map:
                chosen = "basis_mismatch"
            else:
                chosen = "missing_base"
            extra_docs = (problem_map.get("incomparable_basis", []) + problem_map.get("basis_mismatch", [])
                          if chosen in ("incomparable_basis", "basis_mismatch") else [])
            docs_used = sorted(set(available_docs) | set(extra_docs)) or problem_map.get(chosen, [])
        else:
            available_docs = base_field.get("docs", [])
            if "incomparable_basis" in problem_map:
                chosen = "incomparable_basis"
            elif "basis_mismatch" in problem_map:
                chosen = "basis_mismatch"
            else:
                chosen = "missing_current"
            extra_docs = (problem_map.get("incomparable_basis", []) + problem_map.get("basis_mismatch", [])
                          if chosen in ("incomparable_basis", "basis_mismatch") else [])
            docs_used = sorted(set(available_docs) | set(extra_docs)) or problem_map.get(chosen, [])
        if not docs_used:
            for reason in priority:
                if reason in problem_map:
                    chosen = reason
                    docs_used = problem_map.get(reason, [])
                    break
        if not docs_used and chosen in ("basis_mismatch", "incomparable_basis"):
            docs_used = sorted(d["doc_id"] for d in docs.values()
                               if d["doc_type"] in ("original", "repost"))
        if not docs_used and orphan_corrections and chosen in ("missing_base", "missing_current", "missing_comparable_material"):
            chosen = "missing_correction_target"
            docs_used = sorted(c["doc_id"] for c in orphan_corrections)
        return _incomplete_result(chosen or "missing_comparable_material", docs_used, required_basis)

    base = base_field["value"]
    current = current_field["value"]
    threshold = parse_number(delivery["threshold_pct"])
    meets = (current - base) * 100 >= threshold * base
    ratio = (current - base) * 100 / base
    citations = sorted(set(base_field["docs"]) | set(current_field["docs"]))
    return {"judgment": "meets" if meets else "below",
            "reason_code": "meets_threshold" if meets else "below_threshold",
            "citations": citations, "ratio_pct": format_ratio(ratio),
            "basis": required_basis}


def merge_reviewer_outputs(first: dict[str, Any], second: dict[str, Any]) -> dict[str, Any]:
    citations = sorted({str(c) for c in first.get("citations", [])}
                       | {str(c) for c in second.get("citations", [])})
    same = (first.get("judgment") == second.get("judgment")
            and first.get("reason_code") == second.get("reason_code"))
    if first.get("judgment") in ("meets", "below"):
        if first.get("ratio_pct") is not None and second.get("ratio_pct") is not None:
            same = same and first.get("ratio_pct") == second.get("ratio_pct")
    if same:
        return {"judgment": first["judgment"], "reason_code": first["reason_code"],
                "citations": citations, "ratio_pct": first.get("ratio_pct"),
                "basis": first.get("basis")}
    return {"judgment": "insufficient", "reason_code": "unresolved_disagreement",
            "citations": citations, "ratio_pct": None,
            "basis": first.get("basis") or second.get("basis")}


# ---------------------------------------------------------------------------
# Pack loading / validation

def load_public_pack(pack_dir: Path) -> dict[str, Any]:
    tasks_path = pack_dir / "tasks.json"
    config_path = pack_dir / "config.json"
    if not tasks_path.is_file():
        raise ValueError(f"missing {tasks_path}")
    if not config_path.is_file():
        raise ValueError(f"missing {config_path}")
    return {"tasks_obj": read_json(tasks_path), "config": read_json(config_path)}


def validate_pack(pack_dir: Path) -> dict[str, Any]:
    public = load_public_pack(pack_dir)
    tasks_obj = public["tasks_obj"]
    config = public["config"]
    answers_path = pack_dir / "answers.json"
    answers = read_json(answers_path) if answers_path.is_file() else None
    if not isinstance(tasks_obj, dict) or not isinstance(tasks_obj.get("tasks"), list):
        raise ValueError("tasks.json must contain a tasks array")
    if not isinstance(config, dict):
        raise ValueError("config.json must be an object")
    pack_id = tasks_obj.get("pack_id")
    if not isinstance(pack_id, str) or not pack_id:
        raise ValueError("tasks.json pack_id is required")
    task_ids: set[str] = set()
    event_ids: set[str] = set()
    task_count = len(tasks_obj["tasks"])
    for task in tasks_obj["tasks"]:
        if not isinstance(task, dict):
            raise ValueError("each task must be an object")
        tid = task.get("task_id")
        eid = task.get("event_id")
        if not isinstance(tid, str) or not tid:
            raise ValueError("task_id is required")
        if not isinstance(eid, str) or not eid:
            raise ValueError(f"event_id is required for {tid}")
        if tid in task_ids:
            raise ValueError(f"duplicate task_id rejected: {tid}")
        if eid in event_ids:
            raise ValueError(f"duplicate event_id rejected: {eid}")
        task_ids.add(tid)
        event_ids.add(eid)
        if task.get("existing_judgment") not in JUDGMENTS:
            raise ValueError(f"invalid existing_judgment for {tid}")
        if not str(task.get("basis", "")):
            raise ValueError(f"basis is required for {tid}")
        as_of = task.get("as_of_ms")
        if not isinstance(as_of, int) or isinstance(as_of, bool):
            raise ValueError(f"as_of_ms must be integer for {tid}")
        try:
            parse_number(task.get("threshold_pct"))
        except Exception as exc:
            raise ValueError(f"invalid threshold_pct for {tid}") from exc
        materials = task.get("materials")
        if not isinstance(materials, list):
            raise ValueError(f"materials must be a list for {tid}")
        material_ids: set[str] = set()
        doc_ids: set[str] = set()
        for material in materials:
            if not isinstance(material, dict):
                raise ValueError(f"invalid material in {tid}")
            mid = material.get("material_id")
            if not isinstance(mid, str) or not mid or mid in material_ids:
                raise ValueError(f"unique material_id required in {tid}")
            material_ids.add(mid)
            if str(material.get("doc_type", "")) not in DOC_TYPES:
                raise ValueError(f"invalid doc_type in {tid}/{mid}")
            for key in ("published_at_ms", "available_at_ms"):
                if not isinstance(material.get(key), int) or isinstance(material.get(key), bool):
                    raise ValueError(f"{key} must be integer in {tid}/{mid}")
            if material["published_at_ms"] > material["available_at_ms"]:
                raise ValueError(f"published_at_ms > available_at_ms in {tid}/{mid}")
            if not isinstance(material.get("values", {}), dict):
                raise ValueError(f"values must be object in {tid}/{mid}")
            doc_ids.add(str(material.get("doc_id") or mid))
    if not isinstance(config.get("groups"), list) or not config["groups"]:
        raise ValueError("config groups are required")
    for group in config["groups"]:
        if group not in DEFAULT_GROUPS:
            raise ValueError(f"unknown group: {group}")
    budget = config.get("task_budget")
    if not isinstance(budget, dict):
        raise ValueError("config task_budget is required")
    for key in ("max_calls", "max_sim_tokens", "max_sim_ms"):
        if not isinstance(budget.get(key), int) or budget[key] <= 0:
            raise ValueError(f"invalid task_budget.{key}")
    if not isinstance(config.get("worker_policies"), dict):
        raise ValueError("config worker_policies is required")
    if answers is not None:
        validate_answers(answers, task_ids)
    return {"pack_id": pack_id, "task_count": task_count, "answer_count":
            len(answers.get("tasks", {})) if isinstance(answers, dict) else 0,
            "groups": config["groups"], "config": config, "tasks_obj": tasks_obj,
            "answers": answers}


def validate_answers(answers: dict[str, Any], task_ids: set[str]) -> None:
    if not isinstance(answers, dict) or not isinstance(answers.get("tasks"), dict):
        raise ValueError("answers.json must contain tasks object")
    if not isinstance(answers.get("scoring_version"), str):
        raise ValueError("answers scoring_version is required")
    for tid, answer in answers["tasks"].items():
        if tid not in task_ids:
            raise ValueError(f"answer for unknown task rejected: {tid}")
        if not isinstance(answer, dict):
            raise ValueError(f"answer must be object for {tid}")
        judgments = answer.get("acceptable_judgments")
        if not isinstance(judgments, list) or not judgments or any(j not in JUDGMENTS for j in judgments):
            raise ValueError(f"invalid acceptable_judgments for {tid}")
        for key in ("key_event", "no_change"):
            if not isinstance(answer.get(key), bool):
                raise ValueError(f"{key} must be bool for {tid}")
        if not isinstance(answer.get("valid_doc_ids", []), list):
            raise ValueError(f"valid_doc_ids must be list for {tid}")
        if not isinstance(answer.get("required_citation_all", []), list):
            raise ValueError(f"required_citation_all must be list for {tid}")
        any_of = answer.get("required_citation_any_of", [])
        if not isinstance(any_of, list) or any(not isinstance(g, list) for g in any_of):
            raise ValueError(f"required_citation_any_of must be list of lists for {tid}")


def load_answers(path: Path) -> dict[str, Any]:
    answers = read_json(path)
    if not isinstance(answers, dict) or not isinstance(answers.get("tasks"), dict):
        raise ValueError("answers.json must contain tasks object")
    if not isinstance(answers.get("scoring_version"), str):
        raise ValueError("answers scoring_version is required")
    return answers


# ---------------------------------------------------------------------------
# Offline controlled workers and runner

def safe_name(value: str) -> str:
    return urllib.parse.quote(value, safe="") or "_"


def _resolve_cited_doc_ids(delivery: dict[str, Any],
                           output: Any) -> set[str]:
    """Resolve only citations that point at delivered, available public documents."""
    if not isinstance(output, dict):
        return set()
    citations = output.get("citations")
    if not isinstance(citations, list):
        return set()
    as_of = int(delivery.get("as_of_ms", 0))
    mapping: dict[str, str] = {}
    for material in delivery.get("materials", []):
        if int(material.get("available_at_ms", 0)) > as_of:
            continue
        doc_id = str(material.get("doc_id") or material.get("material_id"))
        mapping[doc_id] = doc_id
        material_id = material.get("material_id")
        if material_id is not None:
            mapping[str(material_id)] = doc_id
    resolved: set[str] = set()
    for citation in citations:
        if isinstance(citation, dict):
            citation = citation.get("doc_id") or citation.get("material_id")
        if isinstance(citation, str) and citation in mapping:
            resolved.add(mapping[citation])
    return resolved


def revise_delivery(delivery: dict[str, Any], own_initial: Any,
                    peer_initial: Any, policy: dict[str, Any] | None = None) -> dict[str, Any]:
    """Revision worker: consumes its own sealed initial output and optional peer output.

    The independent self-check is a deterministic re-check over the documents the
    worker itself cited. In C that is the only available input. In D an allowed
    peer initial can surface additional delivered citations; only then does the
    revision reconsider the union of citations. Missing, fictional or irrelevant
    peer citations do not trigger an upgrade. B uses a full-delivery self-check
    policy but receives the same sealed previous_output through this function.
    """
    policy = policy or {}
    mode = str(policy.get("revision_mode", "peer_self"))
    if mode == "full_recheck":
        return solve_delivery(delivery, policy)
    own_docs = _resolve_cited_doc_ids(delivery, own_initial)
    peer_docs = (_resolve_cited_doc_ids(delivery, peer_initial)
                 if isinstance(peer_initial, dict) else set())
    new_peer_docs = peer_docs - own_docs
    focus_policy = dict(policy)
    # A document explicitly present in a previous output or allowed peer output
    # is no longer hidden by the worker's recency slack; this makes the self-check
    # traceable to the actual previous_output it received.
    focus_policy["fresh_slack_ms"] = 0
    if new_peer_docs:
        return solve_delivery(delivery, focus_policy, own_docs | peer_docs)
    if own_docs:
        return solve_delivery(delivery, focus_policy, own_docs)
    if isinstance(own_initial, dict) and own_initial.get("judgment") in JUDGMENTS:
        return dict(own_initial)
    return solve_delivery(delivery, policy)


def _worker_policy(config: dict[str, Any], group: str, worker_id: str, step: str) -> dict[str, Any]:
    policies = config.get("worker_policies", {})
    if group == "A":
        return dict(policies.get("A", {}).get("initial", {}))
    if group == "B":
        return dict(policies.get("B", {}).get(step, {}))
    if group in ("C", "D"):
        reviewers = policies.get(group, {}).get("reviewers", {})
        return dict(reviewers.get(worker_id, {}).get(step, {}))
    raise ValueError(f"unsupported group {group}")


def _copy_cost(config: dict[str, Any], real_ns: int) -> dict[str, Any]:
    step_cost = config.get("step_cost", {})
    return {
        "sim_calls": int(step_cost.get("sim_calls", 1)),
        "sim_tokens": int(step_cost.get("sim_tokens", 100)),
        "sim_ms": int(step_cost.get("sim_ms", 10)),
        "real_elapsed_ns": int(real_ns),
        "cost_known": True,
    }


def _wrong_judgment(output: dict[str, Any], forced: str | None) -> dict[str, Any]:
    alternatives = [j for j in JUDGMENTS if j != output.get("judgment")]
    if forced in JUDGMENTS and forced != output.get("judgment"):
        target = forced
    else:
        target = "below" if output.get("judgment") == "meets" else "meets"
    result = dict(output)
    result["judgment"] = target
    if target == "insufficient":
        result["reason_code"] = "simulated_wrong"
        result["ratio_pct"] = None
    elif target == "meets":
        result["reason_code"] = "meets_threshold"
    else:
        result["reason_code"] = "below_threshold"
    return result


def _apply_fault(record: dict[str, Any], fault: dict[str, Any] | None,
                 config: dict[str, Any]) -> list[dict[str, Any]]:
    if not fault:
        return [record]
    kind = fault.get("kind")
    output = record.get("output")
    if kind == "timeout":
        record = dict(record)
        record["status"] = "timeout"
        record["output"] = None
        record["error"] = "simulated timeout"
        record["fault_injection"] = fault
        return [record]
    if kind == "invalid_output":
        record = dict(record)
        record["output"] = {"judgment": "maybe", "citations": "invalid"}
        record["fault_injection"] = fault
        return [record]
    if kind == "wrong_judgment" and isinstance(output, dict):
        record = dict(record)
        record["output"] = _wrong_judgment(output, fault.get("value"))
        record["fault_injection"] = fault
        return [record]
    if kind == "wrong_citation" and isinstance(output, dict):
        record = dict(record)
        changed = dict(output)
        changed["citations"] = list(fault.get("value") or ["DOC-NOT-DELIVERED"])
        record["output"] = changed
        record["fault_injection"] = fault
        return [record]
    if kind == "unknown_cost":
        record = dict(record)
        cost = dict(record["cost"])
        cost["sim_tokens"] = "unknown"
        cost["cost_known"] = False
        record["cost"] = cost
        record["fault_injection"] = fault
        return [record]
    if kind == "over_budget":
        record = dict(record)
        budget = config["task_budget"]
        cost = dict(record["cost"])
        cost["sim_calls"] = int(budget["max_calls"]) + 1
        cost["sim_tokens"] = int(budget["max_sim_tokens"]) + 100
        cost["sim_ms"] = int(budget["max_sim_ms"]) + 10
        record["cost"] = cost
        record["fault_injection"] = fault
        return [record]
    if kind == "duplicate_conflict" and isinstance(output, dict):
        first = dict(record)
        first["fault_injection"] = fault
        second = dict(record)
        changed = _wrong_judgment(output, fault.get("value"))
        second["output"] = changed
        second["fault_injection"] = fault
        return [first, second]
    return [record]


def _fault_for(config: dict[str, Any], task_id: str, group: str,
               worker_id: str, step: str) -> dict[str, Any] | None:
    for injection in config.get("fault_injections", []) or []:
        if (injection.get("task_id") == task_id and injection.get("group") == group
                and injection.get("worker_id") == worker_id
                and injection.get("step") == step):
            return injection
    return None


def _execute_call(run_dir: Path, config: dict[str, Any], group: str,
                  task_delivery: dict[str, Any], worker_id: str, step: str,
                  extra_input: dict[str, Any], budget_state: dict[str, int]) -> tuple[list[dict[str, Any]], Any]:
    task_id = task_delivery["task_id"]
    event_id = task_delivery["event_id"]
    step_cost = config.get("step_cost", {})
    need = {
        "sim_calls": int(step_cost.get("sim_calls", 1)),
        "sim_tokens": int(step_cost.get("sim_tokens", 100)),
        "sim_ms": int(step_cost.get("sim_ms", 10)),
    }
    budget = config["task_budget"]
    exceeds = (budget_state["sim_calls"] + need["sim_calls"] > int(budget["max_calls"])
               or budget_state["sim_tokens"] + need["sim_tokens"] > int(budget["max_sim_tokens"])
               or budget_state["sim_ms"] + need["sim_ms"] > int(budget["max_sim_ms"]))
    input_obj = {"delivery": task_delivery, "worker_id": worker_id, "step": step}
    input_obj.update(extra_input)
    rel_path = Path("deliveries") / group / safe_name(task_id) / f"{worker_id}_{step}.json"
    input_path = run_dir / rel_path
    write_json(input_path, input_obj)
    input_hash = sha256_file(input_path)
    if exceeds:
        record = {
            "task_id": task_id, "event_id": event_id, "group": group,
            "worker_id": worker_id, "step": step, "attempt": 1,
            "status": "budget_exceeded", "output": None,
            "error": "task budget exceeded before call",
            "input_path": rel_path.as_posix(), "input_sha256": input_hash,
            "cost": {"sim_calls": 0, "sim_tokens": 0, "sim_ms": 0,
                     "real_elapsed_ns": 0, "cost_known": True},
        }
        return [record], None
    budget_state["sim_calls"] += need["sim_calls"]
    budget_state["sim_tokens"] += need["sim_tokens"]
    budget_state["sim_ms"] += need["sim_ms"]
    policy = _worker_policy(config, group, worker_id, step)
    started = time.perf_counter_ns()
    if step in ("self_check", "revision"):
        peer_input = extra_input.get("peer_initial") if group == "D" else None
        output = revise_delivery(task_delivery, extra_input.get("previous_output"),
                                 peer_input, policy)
    else:
        output = solve_delivery(task_delivery, policy)
    elapsed = time.perf_counter_ns() - started
    record = {
        "task_id": task_id, "event_id": event_id, "group": group,
        "worker_id": worker_id, "step": step, "attempt": 1,
        "status": "ok", "output": output, "error": "",
        "input_path": rel_path.as_posix(), "input_sha256": input_hash,
        "cost": _copy_cost(config, elapsed),
    }
    fault = _fault_for(config, task_id, group, worker_id, step)
    records = _apply_fault(record, fault, config)
    returned_output = records[0].get("output") if len(records) == 1 else output
    return records, returned_output


def _merge_record(run_dir: Path, config: dict[str, Any], group: str,
                  delivery: dict[str, Any], reviewer_outputs: dict[str, Any],
                  records: list[dict[str, Any]]) -> None:
    task_id = delivery["task_id"]
    event_id = delivery["event_id"]
    input_obj = {"delivery": delivery, "worker_id": f"{group}-merge",
                 "step": "merge", "reviewer_final": reviewer_outputs}
    rel = Path("merges") / group / safe_name(task_id) / "merge_input.json"
    input_path = run_dir / rel
    write_json(input_path, input_obj)
    started = time.perf_counter_ns()
    worker_ids = sorted(reviewer_outputs.keys())
    if len(worker_ids) == 2 and isinstance(reviewer_outputs[worker_ids[0]], dict) \
            and isinstance(reviewer_outputs[worker_ids[1]], dict):
        merged = merge_reviewer_outputs(reviewer_outputs[worker_ids[0]],
                                        reviewer_outputs[worker_ids[1]])
        status = "ok"
        error = ""
    else:
        merged = None
        status = "invalid_inputs"
        error = "reviewer final output missing or invalid"
    elapsed = time.perf_counter_ns() - started
    records.append({
        "task_id": task_id, "event_id": event_id, "group": group,
        "worker_id": f"{group}-merge", "step": "merge", "attempt": 1,
        "status": status, "output": merged, "error": error,
        "input_path": rel.as_posix(), "input_sha256": sha256_file(input_path),
        "cost": {"sim_calls": 0, "sim_tokens": 0, "sim_ms": 0,
                 "real_elapsed_ns": int(elapsed), "cost_known": True,
                 "cost_note": "local deterministic merge rule; zero simulated cost by experiment protocol"},
    })


def _run_group_task(run_dir: Path, config: dict[str, Any], group: str,
                    delivery: dict[str, Any], records: list[dict[str, Any]]) -> None:
    budget_state = {"sim_calls": 0, "sim_tokens": 0, "sim_ms": 0}

    def call(worker_id: str, step: str, extra: dict[str, Any] | None = None) -> Any:
        recs, out = _execute_call(run_dir, config, group, delivery, worker_id,
                                  step, extra or {}, budget_state)
        records.extend(recs)
        return out

    if group == "A":
        call("A-program", "initial", {})
        return
    if group == "B":
        initial = call("B-solo", "initial", {})
        call("B-solo", "self_check", {"previous_output": initial})
        return
    if group == "C":
        policies = config["worker_policies"].get("C", {}).get("reviewers", {})
        reviewer_ids = sorted(policies.keys())
        finals: dict[str, Any] = {}
        for worker_id in reviewer_ids:
            initial = call(worker_id, "initial", {})
            final = call(worker_id, "self_check", {"previous_output": initial})
            finals[worker_id] = final
        _merge_record(run_dir, config, group, delivery, finals, records)
        return
    if group == "D":
        policies = config["worker_policies"].get("D", {}).get("reviewers", {})
        reviewer_ids = sorted(policies.keys())
        initials: dict[str, Any] = {}
        for worker_id in reviewer_ids:
            initials[worker_id] = call(worker_id, "initial", {})
        finals: dict[str, Any] = {}
        for worker_id in reviewer_ids:
            peer_ids = [wid for wid in reviewer_ids if wid != worker_id]
            peer_initial = initials.get(peer_ids[0]) if peer_ids else None
            final = call(worker_id, "revision",
                         {"previous_output": initials.get(worker_id),
                          "peer_initial": peer_initial,
                          "message_exchange_cost": {"sim_calls": 0, "sim_tokens": 0,
                                                    "sim_ms": 0, "cost_known": True,
                                                    "cost_note": "local sealed message copy; zero simulated cost"}})
            finals[worker_id] = final
        _merge_record(run_dir, config, group, delivery, finals, records)
        return
    raise ValueError(f"unsupported group: {group}")


def run_experiment(pack_dir: Path, out_dir: Path) -> dict[str, Any]:
    if out_dir.exists():
        raise ValueError(f"refusing existing output directory: {out_dir}")
    public = load_public_pack(pack_dir)
    # Validate public structure without reading answers.json.
    tasks_obj = public["tasks_obj"]
    config = public["config"]
    temp_pack = None
    try:
        # validate_pack also optionally reads answers; for run we validate public
        # fields directly by checking the task list here.
        if not isinstance(tasks_obj, dict) or not isinstance(tasks_obj.get("tasks"), list):
            raise ValueError("tasks.json must contain a tasks array")
        if not isinstance(config.get("groups"), list) or not config["groups"]:
            raise ValueError("config groups required")
        if not isinstance(config.get("worker_policies"), dict):
            raise ValueError("config worker_policies required")
        if not isinstance(config.get("task_budget"), dict):
            raise ValueError("config task_budget required")
        out_dir.mkdir(parents=True, exist_ok=False)
        records: list[dict[str, Any]] = []
        task_ids: list[str] = []
        event_ids: list[str] = []
        task_public_index: dict[str, Any] = {}
        seen_ids: set[str] = set()
        seen_events: set[str] = set()
        for task in tasks_obj["tasks"]:
            tid = task.get("task_id")
            eid = task.get("event_id")
            if not isinstance(tid, str) or not tid or tid in seen_ids:
                raise ValueError(f"invalid/duplicate task_id: {tid}")
            if not isinstance(eid, str) or not eid or eid in seen_events:
                raise ValueError(f"invalid/duplicate event_id: {eid}")
            seen_ids.add(tid)
            seen_events.add(eid)
            task_ids.append(tid)
            event_ids.append(eid)
            delivery = build_delivery(task)
            task_public_index[tid] = {
                "event_id": eid,
                "as_of_ms": delivery["as_of_ms"],
                "delivery_sha256": sha256_bytes(canonical_json(delivery).encode("utf-8")),
                "materials": [
                    {"material_id": m["material_id"],
                     "doc_id": str(m.get("doc_id") or m["material_id"]),
                     "available_at_ms": m["available_at_ms"],
                     "content_sha256": sha256_bytes(canonical_json(m).encode("utf-8"))}
                    for m in delivery["materials"]
                ],
            }
            for group in config["groups"]:
                _run_group_task(out_dir, config, group, delivery, records)
        manifest = {
            "e03_version": E03_VERSION,
            "scoring_version": SCORING_VERSION,
            "pack_id": tasks_obj.get("pack_id"),
            "pack_version": tasks_obj.get("version"),
            "groups": list(config["groups"]),
            "task_ids": task_ids,
            "event_ids": event_ids,
            "task_count": len(task_ids),
            "tasks_file_sha256": sha256_file(pack_dir / "tasks.json"),
            "config_file_sha256": sha256_file(pack_dir / "config.json"),
            "config": config,
            "task_public_index": task_public_index,
            "answers_read": False,
            "delivery_policy": "available_at_ms <= as_of_ms only; future materials excluded",
        }
        write_json(out_dir / "run_manifest.json", manifest)
        write_jsonl(out_dir / "trajectories.jsonl", records)
        return {"ok": True, "out": str(out_dir), "task_count": len(task_ids),
                "groups": config["groups"], "records": len(records)}
    except Exception:
        if out_dir.exists() and temp_pack is None:
            # Only remove a directory created by this failed run.
            pass
        raise


# ---------------------------------------------------------------------------
# Offline scoring (answers never needed by the runner)

def _contains_forbidden_key(obj: Any, forbidden: set[str]) -> bool:
    if isinstance(obj, dict):
        if forbidden.intersection(obj.keys()):
            return True
        return any(_contains_forbidden_key(v, forbidden) for v in obj.values())
    if isinstance(obj, list):
        return any(_contains_forbidden_key(v, forbidden) for v in obj)
    return False


def _delivery_public_check(delivery: Any) -> tuple[bool, str]:
    if not isinstance(delivery, dict):
        return False, "delivery_not_object"
    forbidden = {"category", "key_event", "no_change", "acceptable_judgments",
                 "answer", "expected_judgment", "stratum", "grade",
                 "expected_ratio_pct", "required_ratio_pct", "valid_doc_ids",
                 "required_citation_all", "required_citation_any_of"}
    if _contains_forbidden_key(delivery, forbidden):
        return False, "answer_or_label_in_delivery"
    if not isinstance(delivery.get("materials"), list):
        return False, "delivery_materials_missing"
    as_of = delivery.get("as_of_ms")
    if not isinstance(as_of, int):
        return False, "delivery_as_of_invalid"
    for material in delivery["materials"]:
        if not isinstance(material, dict):
            return False, "delivery_material_invalid"
        if not isinstance(material.get("available_at_ms"), int):
            return False, "delivery_material_time_invalid"
        if material["available_at_ms"] > as_of:
            return False, "future_material_delivered"
    return True, ""

def _normalize_citations(output: Any) -> tuple[list[str] | None, str]:
    if not isinstance(output, dict):
        return None, "output_not_object"
    judgment = output.get("judgment")
    if judgment not in JUDGMENTS:
        return None, "invalid_judgment"
    reason = output.get("reason_code")
    if not isinstance(reason, str) or not reason:
        return None, "invalid_reason_code"
    raw = output.get("citations")
    if not isinstance(raw, list):
        return None, "invalid_citations_type"
    citations: list[str] = []
    for entry in raw:
        if isinstance(entry, str) and entry:
            citations.append(entry)
        elif isinstance(entry, dict):
            value = entry.get("doc_id") or entry.get("material_id")
            if isinstance(value, str) and value:
                citations.append(value)
            else:
                return None, "invalid_citation_entry"
        else:
            return None, "invalid_citation_entry"
    return citations, ""


def _delivery_lookup(delivery: dict[str, Any]) -> tuple[set[str], dict[str, str]]:
    doc_ids: set[str] = set()
    alias: dict[str, str] = {}
    for material in delivery.get("materials", []):
        doc_id = str(material.get("doc_id") or material.get("material_id"))
        doc_ids.add(doc_id)
        alias[doc_id] = doc_id
        alias[str(material.get("material_id"))] = doc_id
    return doc_ids, alias


def qualify_output(output: Any, answer: dict[str, Any],
                   delivery: dict[str, Any]) -> tuple[bool, list[str], dict[str, Any]]:
    reasons: list[str] = []
    citations, err = _normalize_citations(output)
    if err:
        return False, [err], {"citations": []}
    assert citations is not None
    doc_ids, alias = _delivery_lookup(delivery)
    valid_docs = set(str(x) for x in answer.get("valid_doc_ids", []))
    required_all = [str(x) for x in answer.get("required_citation_all", [])]
    required_any = [[str(x) for x in group] for group in answer.get("required_citation_any_of", [])]

    resolved: list[str] = []
    for citation in citations:
        if citation not in alias:
            reasons.append("invalid_citation")
            continue
        doc_id = alias[citation]
        if doc_id not in doc_ids:
            reasons.append("invalid_citation")
            continue
        if doc_id not in valid_docs:
            reasons.append("invalid_citation")
            continue
        resolved.append(doc_id)
    resolved_set = set(resolved)
    # Citing only a superseded original is not enough when a visible correction
    # targets that original: lineage citation may include the original, but the
    # correction must also be cited for the conclusion to remain supported.
    for material in delivery.get("materials", []):
        if str(material.get("doc_type")) != "correction":
            continue
        target = str(material.get("supersedes", ""))
        correction_id = str(material.get("doc_id") or material.get("material_id"))
        if target in resolved_set and correction_id in doc_ids and correction_id not in resolved_set:
            reasons.append("missing_correction_citation")
    if any(doc not in resolved_set for doc in required_all):
        reasons.append("missing_required_citation")
    for group in required_any:
        if group and not any(doc in resolved_set for doc in group):
            reasons.append("missing_required_citation")
    judgment = output.get("judgment")
    ok_judgments = set(answer.get("acceptable_judgments", []))
    if judgment not in ok_judgments:
        reasons.append("wrong_judgment")
    ok_reasons = answer.get("acceptable_reason_codes")
    if isinstance(ok_reasons, list) and ok_reasons:
        if output.get("reason_code") not in set(ok_reasons):
            reasons.append("wrong_reason_code")
    if output.get("reason_code") == "unresolved_disagreement":
        reasons.append("unresolved_disagreement")
    requirement = None
    for key in ("required_ratio_pct", "expected_ratio_pct"):
        if key in answer and answer.get(key) is not None:
            requirement = answer.get(key)
            break
    if requirement is not None:
        try:
            wanted_ratio = parse_number(requirement)
            actual_raw = output.get("ratio_pct")
            actual_ratio = None if actual_raw is None else parse_number(actual_raw)
        except Exception:
            reasons.append("invalid_ratio_requirement")
        else:
            if actual_ratio is None or actual_ratio != wanted_ratio:
                reasons.append("wrong_ratio_pct")
    qualified = len(reasons) == 0
    return qualified, sorted(set(reasons)), {"citations": sorted(resolved_set)}


# ---------------------------------------------------------------------------
# Scoring run, resource accounting, revision and pairwise metrics

def _record_key(row: dict[str, Any]) -> tuple[str, str, str, str, int]:
    return (str(row.get("task_id")), str(row.get("group")),
            str(row.get("worker_id")), str(row.get("step")), int(row.get("attempt", 1)))


def _extract_cost(row: dict[str, Any]) -> dict[str, Any]:
    cost = row.get("cost")
    result = {"sim_calls": 0, "sim_tokens": 0, "sim_ms": 0,
              "unknown_fields": set(), "cost_known": True,
              "real_elapsed_ns": None}
    if not isinstance(cost, dict):
        result["unknown_fields"] = {"sim_calls", "sim_tokens", "sim_ms"}
        result["cost_known"] = False
        return result
    declared_known = cost.get("cost_known", True) is not False
    for field in ("sim_calls", "sim_tokens", "sim_ms"):
        value = cost.get(field)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            result["unknown_fields"].add(field)
            result["cost_known"] = False
        else:
            result[field] = value
    if not declared_known:
        result["cost_known"] = False
        for field in ("sim_calls", "sim_tokens", "sim_ms"):
            if field not in result["unknown_fields"]:
                result["unknown_fields"].add(field)
    real = cost.get("real_elapsed_ns")
    if isinstance(real, int) and not isinstance(real, bool) and real >= 0:
        result["real_elapsed_ns"] = real
    return result


def _load_run(run_dir: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    manifest_path = run_dir / "run_manifest.json"
    traj_path = run_dir / "trajectories.jsonl"
    if not manifest_path.is_file() or not traj_path.is_file():
        raise ValueError("run directory lacks run_manifest.json or trajectories.jsonl")
    manifest = read_json(manifest_path)
    records = read_jsonl(traj_path)
    for index, row in enumerate(records):
        if not isinstance(row, dict):
            raise ValueError(f"trajectory row {index + 1} is not an object")
        row["_row_index"] = index
    return manifest, records


def _collect_revision(initial_ok: bool, initial_correct: bool,
                      revised_ok: bool, revised_correct: bool) -> str:
    if not initial_ok or not revised_ok:
        return "unjudged"
    if not initial_correct and revised_correct:
        return "wrong_to_correct"
    if initial_correct and not revised_correct:
        return "correct_to_wrong"
    if initial_correct and revised_correct:
        return "both_correct"
    return "both_wrong"


def _answer_for(answers: dict[str, Any], task_id: str) -> dict[str, Any] | None:
    answer = answers.get("tasks", {}).get(task_id)
    return answer if isinstance(answer, dict) else None


def _delivery_union(deliveries: list[dict[str, Any]]) -> dict[str, Any] | None:
    valid = [d for d in deliveries if isinstance(d, dict) and "materials" in d]
    if not valid:
        return None
    combined = dict(valid[0])
    materials: dict[str, dict[str, Any]] = {}
    for delivery in valid:
        for material in delivery.get("materials", []):
            mid = str(material.get("material_id", ""))
            if mid and mid not in materials:
                materials[mid] = material
    combined["materials"] = sorted(materials.values(),
                                   key=lambda m: (int(m.get("available_at_ms", 0)),
                                                  str(m.get("material_id", ""))))
    return combined


def _output_structurally_valid(output: Any) -> bool:
    citations, err = _normalize_citations(output)
    return not err and citations is not None


def _step_record(key_rows: dict[tuple[str, str, str, str, int], list[dict[str, Any]]],
                 task_id: str, group: str, worker_id: str, step: str) -> tuple[dict[str, Any] | None, bool]:
    rows = key_rows.get((task_id, group, worker_id, step, 1), [])
    if not rows:
        return None, False
    return rows[0], len(rows) > 1



def _validate_step_input_payload(row, task_id, group, worker_id, step, key_rows, config):
    issues = []
    input_obj = row.get("_input_obj")
    if not isinstance(input_obj, dict):
        return ["input_payload_missing"]
    keys = set(input_obj.keys())
    base_keys = {"delivery", "worker_id", "step"}

    def initial_output(wid):
        rows = key_rows.get((task_id, group, wid, "initial", 1), [])
        return rows[0].get("output") if rows else None

    if step == "initial":
        if "peer_initial" in keys:
            issues.append(f"premature_peer_input:{worker_id}:{step}")
        if "previous_output" in keys:
            issues.append(f"premature_previous_output:{worker_id}:{step}")
        if keys - base_keys:
            issues.append(f"unexpected_step_input:{worker_id}:{step}")
        return issues

    if step == "self_check":
        if "peer_initial" in keys:
            issues.append(f"peer_input_in_independent_stage:{worker_id}:{step}")
        if keys - (base_keys | {"previous_output"}):
            issues.append(f"unexpected_step_input:{worker_id}:{step}")
        if "previous_output" not in input_obj or not isinstance(input_obj.get("previous_output"), dict):
            issues.append(f"missing_previous_output:{worker_id}:{step}")
        else:
            expected_initial = initial_output(worker_id)
            if expected_initial is None or canonical_json(input_obj.get("previous_output")) != canonical_json(expected_initial):
                issues.append(f"previous_output_mismatch:{worker_id}:{step}")
        return issues

    if step == "revision":
        allowed = base_keys | {"previous_output", "peer_initial", "message_exchange_cost"}
        if keys - allowed:
            issues.append(f"unexpected_step_input:{worker_id}:{step}")
        if "previous_output" not in input_obj or not isinstance(input_obj.get("previous_output"), dict):
            issues.append(f"missing_previous_output:{worker_id}:{step}")
        else:
            expected_initial = initial_output(worker_id)
            if expected_initial is None or canonical_json(input_obj.get("previous_output")) != canonical_json(expected_initial):
                issues.append(f"previous_output_mismatch:{worker_id}:{step}")
        peer_value = input_obj.get("peer_initial")
        if "peer_initial" not in input_obj or not isinstance(peer_value, dict):
            issues.append(f"missing_peer_initial:{worker_id}:{step}")
        else:
            reviewers = sorted(config.get("worker_policies", {}).get(group, {}).get("reviewers", {}).keys())
            peers = [wid for wid in reviewers if wid != worker_id]
            if not peers:
                issues.append(f"invalid_peer_configuration:{worker_id}:{step}")
            else:
                expected_peer = initial_output(peers[0])
                if expected_peer is None or canonical_json(peer_value) != canonical_json(expected_peer):
                    issues.append(f"peer_initial_mismatch:{worker_id}:{step}")
        return issues

    issues.append(f"unexpected_step:{worker_id}:{step}")
    return issues


def _check_task_delivery_consistency(records):
    by_task = {}
    for row in records:
        if isinstance(row.get("_delivery"), dict):
            by_task.setdefault(str(row.get("task_id")), []).append(row)
    for rows in by_task.values():
        snapshots = {canonical_json(row["_delivery"]) for row in rows}
        if len(snapshots) > 1:
            for row in rows:
                row["input_verified"] = False
                row["_input_error"] = "inconsistent_task_delivery"


def _evaluate_group_task(task_id: str, event_id: str, group: str,
                         config: dict[str, Any], answer: dict[str, Any] | None,
                         all_rows: list[dict[str, Any]],
                         key_rows: dict[tuple[str, str, str, str, int], list[dict[str, Any]]],
                         run_dir: Path) -> dict[str, Any]:
    worker_issues: list[str] = []
    judgeable = True
    detail: dict[str, Any] = {
        "task_id": task_id, "event_id": event_id, "group": group,
        "qualified": False, "judgeable": False, "reasons": [],
        "final_output": None, "final_reason_code": None,
        "key_event": bool(answer.get("key_event")) if answer else False,
        "no_change": bool(answer.get("no_change")) if answer else False,
        "revision_effect": {}, "reviewer_details": {},
        "resources": {"sim_calls": 0, "sim_tokens": 0, "sim_ms": 0,
                      "unknown_cost_fields": 0, "records": len(all_rows),
                      "real_elapsed_ns": 0, "duplicate_record_keys": 0,
                      "duplicate_conflict_keys": 0, "missing_required_steps": 0,
                      "known_not_executed_calls": 0,
                      "attempt_accounting_complete": True},
        "disagreement_unresolved": False,
        "aggregation_lost_correct": False,
        "both_initial_wrong": False,
        "no_change_false_alarm": False,
        "internal_waiting": 0,
        "controlled_fault": any(isinstance(r, dict) and "fault_injection" in r for r in all_rows),
    }
    seen_keys: dict[tuple[str, str, str, str, int], list[dict[str, Any]]] = {}
    for row in all_rows:
        seen_keys.setdefault(_record_key(row), []).append(row)
    duplicate_exact = False
    duplicate_conflict = False
    for rows in seen_keys.values():
        if len(rows) > 1:
            snapshots = {canonical_json({"status": r.get("status"), "output": r.get("output"),
                                         "cost": r.get("cost")}) for r in rows}
            if len(snapshots) > 1:
                duplicate_conflict = True
            else:
                duplicate_exact = True
    if duplicate_conflict:
        worker_issues.append("conflicting_duplicate_rows")
        judgeable = False
    elif duplicate_exact:
        worker_issues.append("duplicate_trajectory_rows")
        judgeable = False
    resources = detail["resources"]
    resources["duplicate_record_keys"] = sum(1 for rows in seen_keys.values() if len(rows) > 1)
    resources["duplicate_conflict_keys"] = sum(
        1 for rows in seen_keys.values() if len(rows) > 1 and len({
            canonical_json({"status": r.get("status"), "output": r.get("output"), "cost": r.get("cost")})
            for r in rows}) > 1)

    unknown_fields_count = 0
    for key, rows in seen_keys.items():
        extracted = [_extract_cost(r) for r in rows]
        snapshots = {canonical_json({"status": r.get("status"), "output": r.get("output"),
                                     "cost": r.get("cost")}) for r in rows}
        if len(rows) > 1 and len(snapshots) > 1:
            cost = {"sim_calls": 0, "sim_tokens": 0, "sim_ms": 0,
                    "unknown_fields": set(), "cost_known": False,
                    "real_elapsed_ns": None}
            for field in ("sim_calls", "sim_tokens", "sim_ms"):
                values = [e[field] for e in extracted if field not in e["unknown_fields"]]
                if len(values) == len(extracted):
                    cost[field] = min(values)
                else:
                    cost["unknown_fields"].add(field)
        else:
            cost = extracted[0]
        resources["sim_calls"] += cost["sim_calls"]
        resources["sim_tokens"] += cost["sim_tokens"]
        resources["sim_ms"] += cost["sim_ms"]
        if cost["real_elapsed_ns"] is not None:
            resources["real_elapsed_ns"] += cost["real_elapsed_ns"]
        if cost["unknown_fields"] or cost["cost_known"] is False:
            unknown_fields_count += 1
    for row in all_rows:
        status = row.get("status")
        if status == "timeout":
            worker_issues.append("timeout")
            judgeable = False
        elif status == "budget_exceeded":
            resources["known_not_executed_calls"] += 1
            worker_issues.append("budget_exceeded")
            judgeable = False
        elif status not in ("ok", "invalid_inputs"):
            worker_issues.append(f"status_{status}")
            judgeable = False
    resources["unknown_cost_fields"] = unknown_fields_count
    budget = config["task_budget"]
    if (resources["sim_calls"] > int(budget["max_calls"])
            or resources["sim_tokens"] > int(budget["max_sim_tokens"])):
        worker_issues.append("budget_exceeded")
        judgeable = False
    if resources["sim_ms"] > int(budget["max_sim_ms"]):
        worker_issues.append("deadline_exceeded")
        judgeable = False

    def check_record(key_row: tuple[dict[str, Any] | None, bool], worker: str,
                     step: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        nonlocal judgeable
        row, duplicated = key_row
        if row is None:
            worker_issues.append(f"missing_step:{worker}:{step}")
            judgeable = False
            return None, None
        if duplicated:
            worker_issues.append("duplicate_trajectory_rows")
            judgeable = False
        if row.get("status") != "ok":
            worker_issues.append(f"step_status:{worker}:{step}:{row.get('status')}")
            judgeable = False
        if row.get("input_verified") is not True:
            worker_issues.append(f"input_integrity:{worker}:{step}")
            if row.get("_input_error"):
                worker_issues.append(str(row.get("_input_error")))
            judgeable = False
        else:
            payload_issues = _validate_step_input_payload(
                row, task_id, group, worker, step, key_rows, config)
            if payload_issues:
                worker_issues.extend(payload_issues)
                judgeable = False
        delivery = row.get("_delivery")
        output = row.get("output") if isinstance(row.get("output"), dict) else None
        if output is None:
            if row.get("status") == "ok":
                worker_issues.append(f"invalid_output:{worker}:{step}")
            judgeable = False
        return output, delivery

    def individual_correct(output: Any, delivery: Any) -> tuple[bool, bool]:
        if answer is None or not isinstance(output, dict) or not isinstance(delivery, dict):
            return False, False
        if not _output_structurally_valid(output):
            return False, False
        qualified, _, _ = qualify_output(output, answer, delivery)
        return True, qualified

    delivery_candidates: list[dict[str, Any]] = []
    final_output: Any = None
    if group == "A":
        row, _ = _step_record(key_rows, task_id, group, "A-program", "initial")
        out, delivery = check_record((row, False), "A-program", "initial")
        if delivery:
            delivery_candidates.append(delivery)
        final_output = out
    elif group == "B":
        row1, _ = _step_record(key_rows, task_id, group, "B-solo", "initial")
        row2, _ = _step_record(key_rows, task_id, group, "B-solo", "self_check")
        initial, del1 = check_record((row1, False), "B-solo", "initial")
        revised, del2 = check_record((row2, False), "B-solo", "self_check")
        for d in (del1, del2):
            if d:
                delivery_candidates.append(d)
        final_output = revised
        init_ok, init_correct = individual_correct(initial, del1)
        rev_ok, rev_correct = individual_correct(revised, del2)
        detail["revision_effect"] = {
            "B-solo": _collect_revision(init_ok, init_correct, rev_ok, rev_correct)}
    else:
        policies = config.get("worker_policies", {}).get(group, {}).get("reviewers", {})
        reviewer_ids = sorted(policies.keys())
        revision_step = "self_check" if group == "C" else "revision"
        initial_states: dict[str, tuple[bool, bool]] = {}
        revised_outputs: dict[str, Any] = {}
        for worker in reviewer_ids:
            row_init, _ = _step_record(key_rows, task_id, group, worker, "initial")
            row_rev, _ = _step_record(key_rows, task_id, group, worker, revision_step)
            init_out, init_del = check_record((row_init, False), worker, "initial")
            rev_out, rev_del = check_record((row_rev, False), worker, revision_step)
            for d in (init_del, rev_del):
                if d:
                    delivery_candidates.append(d)
            initial_states[worker] = individual_correct(init_out, init_del)
            rev_ok, rev_correct = individual_correct(rev_out, rev_del)
            detail["revision_effect"][worker] = _collect_revision(
                initial_states[worker][0], initial_states[worker][1], rev_ok, rev_correct)
            revised_outputs[worker] = rev_out
            detail["reviewer_details"][worker] = {
                "initial": init_out, "revised": rev_out,
                "revised_qualified": rev_correct,
            }
        if len(reviewer_ids) >= 2:
            both_valid = all(initial_states[w][0] for w in reviewer_ids[:2])
            both_wrong = all(initial_states[w][0] and not initial_states[w][1]
                             for w in reviewer_ids[:2])
            detail["both_initial_wrong"] = bool(both_valid and both_wrong)
        if len(reviewer_ids) == 2 and all(isinstance(revised_outputs.get(w), dict)
                                           for w in reviewer_ids):
            derived = merge_reviewer_outputs(revised_outputs[reviewer_ids[0]],
                                              revised_outputs[reviewer_ids[1]])
            final_output = derived
            merge_key = (task_id, group, f"{group}-merge", "merge", 1)
            merge_rows = key_rows.get(merge_key, [])
            if len(merge_rows) != 1:
                worker_issues.append("missing_or_duplicate_merge_record")
                judgeable = False
            else:
                merge_row = merge_rows[0]
                if merge_row.get("status") != "ok":
                    worker_issues.append("merge_status_not_ok")
                    judgeable = False
                if merge_row.get("input_verified") is not True:
                    worker_issues.append("merge_input_integrity")
                    judgeable = False
                else:
                    merge_input = merge_row.get("_input_obj")
                    if not isinstance(merge_input, dict):
                        worker_issues.append("merge_input_integrity")
                        judgeable = False
                    else:
                        if set(merge_input.keys()) - {"delivery", "worker_id", "step", "reviewer_final"}:
                            worker_issues.append("merge_input_unexpected_field")
                            judgeable = False
                        expected_reviewer_final = {w: revised_outputs.get(w) for w in reviewer_ids}
                        if canonical_json(merge_input.get("reviewer_final")) != canonical_json(expected_reviewer_final):
                            worker_issues.append("merge_input_mismatch")
                            judgeable = False
                stored = merge_row.get("output")
                if not isinstance(stored, dict):
                    worker_issues.append("invalid_merge_output")
                    judgeable = False
                else:
                    same = (stored.get("judgment") == derived.get("judgment")
                            and stored.get("reason_code") == derived.get("reason_code")
                            and sorted(stored.get("citations", [])) == sorted(derived.get("citations", []))
                            and stored.get("ratio_pct") == derived.get("ratio_pct"))
                    if not same:
                        worker_issues.append("merge_record_mismatch")
                        judgeable = False
            if final_output.get("reason_code") == "unresolved_disagreement":
                detail["disagreement_unresolved"] = True
            if any(detail["reviewer_details"][w].get("revised_qualified") for w in reviewer_ids):
                detail["aggregation_lost_correct"] = True
        else:
            if len(reviewer_ids) != 2:
                worker_issues.append("invalid_reviewer_configuration")
            judgeable = False
            final_output = None

    combined_delivery = _delivery_union(delivery_candidates)
    qualify_reasons: list[str] = []
    final_qualified = False
    if answer is None:
        worker_issues.append("missing_answer")
        judgeable = False
    elif not isinstance(final_output, dict) or combined_delivery is None:
        qualify_reasons.append("missing_final_output")
    else:
        final_qualified, q_reasons, _ = qualify_output(final_output, answer, combined_delivery)
        qualify_reasons.extend(q_reasons)
    missing_steps_count = sum(1 for issue in worker_issues if issue.startswith("missing_step:"))
    resources["missing_required_steps"] = missing_steps_count
    resources["attempt_accounting_complete"] = bool(
        resources["unknown_cost_fields"] == 0
        and missing_steps_count == 0
        and resources["duplicate_record_keys"] == 0
        and resources["duplicate_conflict_keys"] == 0)
    detail["reasons"] = sorted(set(worker_issues + qualify_reasons))
    detail["judgeable"] = bool(judgeable)
    detail["qualified"] = bool(judgeable and final_qualified and not worker_issues)
    detail["final_output"] = final_output if isinstance(final_output, dict) else None
    detail["final_reason_code"] = final_output.get("reason_code") if isinstance(final_output, dict) else None
    if detail["qualified"]:
        detail["aggregation_lost_correct"] = False
    if answer and answer.get("no_change") and isinstance(final_output, dict):
        judgment = final_output.get("judgment")
        if judgment in JUDGMENTS and judgment not in set(answer.get("acceptable_judgments", [])):
            detail["no_change_false_alarm"] = True
    # Remove internal temporary field if present.
    detail.pop("_had_qualified_reviewer", None)
    return detail


def _prepare_records(run_dir: Path, records: list[dict[str, Any]]) -> None:
    root = run_dir.resolve()
    for row in records:
        row["input_verified"] = False
        row["_delivery"] = None
        row["_input_error"] = ""
        rel = row.get("input_path")
        if not isinstance(rel, str) or not rel:
            continue
        path = (run_dir / rel).resolve()
        if root not in path.parents or not path.is_file():
            continue
        try:
            data = path.read_bytes()
        except OSError:
            continue
        if row.get("input_sha256") != sha256_bytes(data):
            continue
        try:
            input_obj = json.loads(data.decode("utf-8"))
        except Exception:
            continue
        delivery = input_obj.get("delivery") if isinstance(input_obj, dict) else None
        ok, delivery_error = _delivery_public_check(delivery)
        if not ok:
            row["_input_error"] = delivery_error
            continue
        if (delivery.get("task_id") != row.get("task_id")
                or delivery.get("event_id") != row.get("event_id")):
            row["_input_error"] = "delivery_task_mismatch"
            continue
        # Workers must not see answer/label-like fields in the input wrapper.
        if set(input_obj.keys()) - {"delivery", "worker_id", "step", "previous_output",
                                    "peer_initial", "message_exchange_cost", "reviewer_final"}:
            row["_input_error"] = "unexpected_input_field"
            continue
        if input_obj.get("worker_id") != row.get("worker_id") \
                or input_obj.get("step") != row.get("step"):
            row["_input_error"] = "input_identity_mismatch"
            continue
        row["_input_obj"] = input_obj
        row["input_verified"] = True
        row["_delivery"] = delivery


def _group_resource_summary(records: list[dict[str, Any]], group: str,
                            details: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    summary = {"records": 0, "unique_records": 0, "attempts": 0,
               "sim_calls": 0, "sim_tokens": 0, "sim_ms": 0,
               "unknown_cost_records": 0, "unknown_cost_fields": 0,
               "known_cost_records": 0, "real_elapsed_ns": 0,
               "cost_known": True, "known_lower_bound": {},
               "duplicate_record_keys": 0, "duplicate_conflict_keys": 0,
               "missing_required_steps": 0, "known_not_executed_calls": 0,
               "attempt_accounting_complete": True, "cost_complete": True}
    group_rows = [row for row in records if row.get("group") == group]
    by_key: dict[tuple[str, str, str, str, int], list[dict[str, Any]]] = {}
    for row in group_rows:
        by_key.setdefault(_record_key(row), []).append(row)
    summary["records"] = len(group_rows)
    summary["unique_records"] = len(by_key)
    summary["attempts"] = len(by_key)
    summary["duplicate_record_keys"] = sum(1 for rows in by_key.values() if len(rows) > 1)
    summary["duplicate_conflict_keys"] = 0
    for key, rows in by_key.items():
        extracted = [_extract_cost(r) for r in rows]
        snapshots = {canonical_json({"status": r.get("status"), "output": r.get("output"),
                                     "cost": r.get("cost")}) for r in rows}
        if len(rows) > 1 and len(snapshots) > 1:
            summary["duplicate_conflict_keys"] += 1
            cost = {"sim_calls": 0, "sim_tokens": 0, "sim_ms": 0,
                    "unknown_fields": set(), "cost_known": False,
                    "real_elapsed_ns": None}
            for field in ("sim_calls", "sim_tokens", "sim_ms"):
                values = [e[field] for e in extracted if field not in e["unknown_fields"]]
                if len(values) == len(extracted):
                    cost[field] = min(values)
                else:
                    cost["unknown_fields"].add(field)
            summary["cost_known"] = False
        else:
            cost = extracted[0]
        summary["sim_calls"] += cost["sim_calls"]
        summary["sim_tokens"] += cost["sim_tokens"]
        summary["sim_ms"] += cost["sim_ms"]
        if cost["real_elapsed_ns"] is not None:
            summary["real_elapsed_ns"] += cost["real_elapsed_ns"]
        if cost["unknown_fields"] or cost["cost_known"] is False:
            summary["unknown_cost_records"] += 1
            summary["unknown_cost_fields"] += max(1, len(cost["unknown_fields"]))
            summary["cost_known"] = False
        else:
            summary["known_cost_records"] += 1
    if details:
        summary["missing_required_steps"] = sum(
            int(d.get("resources", {}).get("missing_required_steps", 0)) for d in details)
        summary["known_not_executed_calls"] = sum(
            int(d.get("resources", {}).get("known_not_executed_calls", 0)) for d in details)
        summary["attempt_accounting_complete"] = bool(
            summary["unknown_cost_fields"] == 0
            and summary["missing_required_steps"] == 0
            and summary["duplicate_record_keys"] == 0
            and summary["duplicate_conflict_keys"] == 0)
    else:
        summary["attempt_accounting_complete"] = bool(
            summary["unknown_cost_fields"] == 0
            and summary["duplicate_record_keys"] == 0
            and summary["duplicate_conflict_keys"] == 0)
    summary["cost_complete"] = summary["attempt_accounting_complete"]
    notes = []
    if not summary["cost_known"]:
        notes.append("unknown cost fields excluded from lower bound")
    if summary["missing_required_steps"]:
        notes.append(f"missing execution records: {summary['missing_required_steps']}")
    if summary["duplicate_record_keys"]:
        notes.append(f"duplicate rows not double-counted/uncertain: {summary['duplicate_record_keys']}")
    if summary["known_not_executed_calls"]:
        notes.append(f"known not-executed calls: {summary['known_not_executed_calls']}")
    summary["known_lower_bound"] = {
        "sim_calls": summary["sim_calls"],
        "sim_tokens": summary["sim_tokens"],
        "sim_ms": summary["sim_ms"],
        "missing_required_steps": summary["missing_required_steps"],
        "note": "; ".join(notes) if notes else "all expected records present and costs known",
    }
    return summary


def _pairwise_result(first_group: str, second_group: str,
                     task_results: dict[str, dict[str, dict[str, Any]]],
                     groups_detail: dict[str, dict[str, Any]]) -> dict[str, Any]:
    result = {
        "first": first_group, "second": second_group,
        "improvement": [], "degradation": [],
        "tie_both_correct": [], "tie_both_wrong": [], "unjudged": [],
    }
    for task_id in sorted(task_results):
        first = task_results[task_id].get(first_group)
        second = task_results[task_id].get(second_group)
        if not first or not second or not first.get("judgeable") or not second.get("judgeable"):
            result["unjudged"].append(task_id)
            continue
        a = bool(first.get("qualified"))
        b = bool(second.get("qualified"))
        if not a and b:
            result["improvement"].append(task_id)
        elif a and not b:
            result["degradation"].append(task_id)
        elif a and b:
            result["tie_both_correct"].append(task_id)
        else:
            result["tie_both_wrong"].append(task_id)
    result["counts"] = {key: len(result[key]) for key in
                        ("improvement", "degradation", "tie_both_correct",
                         "tie_both_wrong", "unjudged")}
    first_info = groups_detail.get(first_group, {})
    second_info = groups_detail.get(second_group, {})
    delta_misses = first_info.get("key_events_unhandled", 0) - second_info.get("key_events_unhandled", 0)
    res_first = first_info.get("resources", {})
    res_second = second_info.get("resources", {})
    cost_known = bool(res_first.get("cost_known")) and bool(res_second.get("cost_known"))
    complete = (bool(res_first.get("cost_complete", res_first.get("attempt_accounting_complete", True)))
                and bool(res_second.get("cost_complete", res_second.get("attempt_accounting_complete", True))))
    delta_tokens = res_second.get("sim_tokens", 0) - res_first.get("sim_tokens", 0)
    unit = None
    reason = ""
    if not cost_known:
        reason = "unknown_cost"
    elif not complete:
        reason = "incomplete_attempt_records"
    elif delta_misses <= 0:
        reason = "no_key_miss_reduction"
    elif delta_tokens < 0:
        reason = "cost_not_higher"
    else:
        unit = {"sim_tokens_increment": delta_tokens,
                "key_misses_reduced": delta_misses,
                "sim_tokens_per_key_miss_reduced": format_ratio(Fraction(delta_tokens, delta_misses)),
                "sim_tokens_per_key_miss_reduced_fraction": f"{delta_tokens}/{delta_misses}"}
    result["cost_per_key_miss_reduced"] = unit
    result["cost_per_key_miss_reduced_reason"] = reason
    return result


def _aggregate_revision(details: list[dict[str, Any]]) -> dict[str, Any]:
    total = {"pairs": 0, "wrong_to_correct": 0, "correct_to_wrong": 0,
             "both_correct": 0, "both_wrong": 0, "unjudged": 0}
    per_worker: dict[str, dict[str, int]] = {}
    for detail in details:
        for worker, state in detail.get("revision_effect", {}).items():
            counts = per_worker.setdefault(worker, {k: 0 for k in total})
            counts["pairs"] += 1
            counts[state] = counts.get(state, 0) + 1
            total["pairs"] += 1
            total[state] = total.get(state, 0) + 1
    return {"total": total, "per_worker": per_worker}


def _verify_public_index(manifest: dict[str, Any], records: list[dict[str, Any]]) -> None:
    index = manifest.get("task_public_index")
    if not isinstance(index, dict):
        return
    for row in records:
        if not row.get("input_verified"):
            continue
        expected = index.get(row.get("task_id"))
        delivery = row.get("_delivery")
        if not isinstance(expected, dict) or not isinstance(delivery, dict):
            row["input_verified"] = False
            row["_input_error"] = "task_index_missing"
            continue
        actual_basic = sorted((str(m.get("material_id")),
                               str(m.get("doc_id") or m.get("material_id")),
                               int(m.get("available_at_ms", -1)))
                              for m in delivery.get("materials", []))
        wanted_basic = sorted((str(m.get("material_id")), str(m.get("doc_id")),
                               int(m.get("available_at_ms", -1)))
                              for m in expected.get("materials", []))
        mismatch = (delivery.get("as_of_ms") != expected.get("as_of_ms")
                    or delivery.get("event_id") != expected.get("event_id")
                    or actual_basic != wanted_basic)
        if not mismatch:
            delivery_hash_expected = expected.get("delivery_sha256")
            if delivery_hash_expected is not None:
                actual_delivery_hash = sha256_bytes(canonical_json(delivery).encode("utf-8"))
                if delivery_hash_expected != actual_delivery_hash:
                    mismatch = True
        if not mismatch:
            actual_by_id = {str(m.get("material_id")): m for m in delivery.get("materials", [])}
            for wanted_material in expected.get("materials", []):
                if "content_sha256" not in wanted_material:
                    continue
                actual_material = actual_by_id.get(str(wanted_material.get("material_id")))
                if actual_material is None or sha256_bytes(
                        canonical_json(actual_material).encode("utf-8")) != wanted_material.get("content_sha256"):
                    mismatch = True
                    break
        if mismatch:
            row["input_verified"] = False
            row["_input_error"] = "delivery_material_set_mismatch"


def _check_initial_snapshot_consistency(groups: list[str],
                                        task_results: dict[str, dict[str, dict[str, Any]]],
                                        config: dict[str, Any]) -> list[str]:
    if "C" not in groups or "D" not in groups:
        return []
    c_ids = sorted(config.get("worker_policies", {}).get("C", {}).get("reviewers", {}).keys())
    d_ids = sorted(config.get("worker_policies", {}).get("D", {}).get("reviewers", {}).keys())
    mismatches: list[str] = []
    if len(c_ids) != len(d_ids):
        return ["reviewer_count_mismatch"]
    for tid in sorted(task_results):
        c_detail = task_results[tid].get("C")
        d_detail = task_results[tid].get("D")
        if not c_detail or not d_detail:
            continue
        if c_detail.get("controlled_fault") or d_detail.get("controlled_fault"):
            continue
        mismatch = False
        for c_worker, d_worker in zip(c_ids, d_ids):
            c_out = (c_detail.get("reviewer_details", {}).get(c_worker, {}) or {}).get("initial")
            d_out = (d_detail.get("reviewer_details", {}).get(d_worker, {}) or {}).get("initial")
            if canonical_json(c_out) != canonical_json(d_out):
                mismatch = True
                break
        if mismatch:
            mismatches.append(tid)
            for group_detail in (c_detail, d_detail):
                group_detail["reasons"] = sorted(set(group_detail.get("reasons", []))
                                                 | {"c_d_initial_snapshot_mismatch"})
                group_detail["judgeable"] = False
                group_detail["qualified"] = False
                group_detail["c_d_initial_snapshot_mismatch"] = True
    return mismatches


def score_run(run_dir: Path, answers_path: Path) -> dict[str, Any]:
    manifest, records = _load_run(run_dir)
    answers = load_answers(answers_path)
    if answers.get("pack_id") and manifest.get("pack_id") and answers["pack_id"] != manifest["pack_id"]:
        raise ValueError("answers pack_id does not match run pack_id")
    _prepare_records(run_dir, records)
    _check_task_delivery_consistency(records)
    _verify_public_index(manifest, records)
    config = manifest.get("config", {})
    groups = list(config.get("groups", []))
    task_ids = list(manifest.get("task_ids", []))
    event_ids = list(manifest.get("event_ids", []))
    task_event = {tid: event_ids[i] if i < len(event_ids) else tid
                  for i, tid in enumerate(task_ids)}

    key_rows: dict[tuple[str, str, str, str, int], list[dict[str, Any]]] = {}
    for row in records:
        key_rows.setdefault(_record_key(row), []).append(row)

    task_results: dict[str, dict[str, dict[str, Any]]] = {tid: {} for tid in task_ids}
    for tid in task_ids:
        answer = _answer_for(answers, tid)
        for group in groups:
            rows = [r for r in records
                    if r.get("task_id") == tid and r.get("group") == group]
            task_results[tid][group] = _evaluate_group_task(
                tid, task_event.get(tid, tid), group, config, answer, rows,
                key_rows, run_dir)

    c_d_initial_mismatches = _check_initial_snapshot_consistency(
        groups, task_results, config)
    answers_tasks = answers.get("tasks", {})
    missing_answer_tasks = [tid for tid in task_ids if tid not in answers_tasks]
    key_tasks = [tid for tid in task_ids
                 if isinstance(answers_tasks.get(tid), dict)
                 and answers_tasks[tid].get("key_event") is True]
    key_events_total = len(key_tasks)
    tasks_total = len(task_ids)

    groups_detail: dict[str, dict[str, Any]] = {}
    for group in groups:
        details = [task_results[tid][group] for tid in task_ids]
        qualified = [d for d in details if d["qualified"]]
        key_unhandled = [d for d in details if d["key_event"] and not d["qualified"]]
        resources = _group_resource_summary(records, group, details)
        qualified_count = len(qualified)
        miss_rate = None
        miss_rate_fraction = None
        if key_events_total > 0:
            miss_rate_fraction = f"{len(key_unhandled)}/{key_events_total}"
            miss_rate = format_ratio(Fraction(len(key_unhandled), key_events_total))
        cost_per_qualified = None
        cost_reason = ""
        if miss_rate is None:
            cost_reason = "empty_key_denominator"
        elif not resources["cost_known"]:
            cost_reason = "unknown_cost"
        elif resources["missing_required_steps"] or resources["duplicate_record_keys"] or resources["duplicate_conflict_keys"]:
            cost_reason = "incomplete_or_duplicate_attempt_records"
        elif qualified_count == 0:
            cost_reason = "zero_qualified_denominator"
        else:
            cost_per_qualified = {
                "sim_tokens": format_ratio(Fraction(resources["sim_tokens"], qualified_count)),
                "sim_calls": format_ratio(Fraction(resources["sim_calls"], qualified_count)),
                "sim_ms": format_ratio(Fraction(resources["sim_ms"], qualified_count)),
            }
        group_detail = {
            "tasks_total": tasks_total,
            "qualified_total": qualified_count,
            "qualified_on_time": qualified_count,
            "unqualified_total": tasks_total - qualified_count,
            "key_events_total": key_events_total,
            "key_events_unhandled": len(key_unhandled),
            "key_events_unhandled_task_ids": [d["task_id"] for d in key_unhandled],
            "key_event_miss_rate": miss_rate,
            "key_event_miss_rate_fraction": miss_rate_fraction,
            "no_change_false_alarms": sum(1 for d in details if d["no_change_false_alarm"]),
            "no_change_false_alarm_task_ids": [d["task_id"] for d in details if d["no_change_false_alarm"]],
            "both_initial_wrong": sum(1 for d in details if d["both_initial_wrong"]),
            "both_initial_wrong_task_ids": [d["task_id"] for d in details if d["both_initial_wrong"]],
            "disagreement_unresolved": sum(1 for d in details if d["disagreement_unresolved"]),
            "disagreement_unresolved_task_ids": [d["task_id"] for d in details if d["disagreement_unresolved"]],
            "aggregation_lost_correct": sum(1 for d in details if d["aggregation_lost_correct"]),
            "aggregation_lost_correct_task_ids": [d["task_id"] for d in details if d["aggregation_lost_correct"]],
            "human_intervention": 0,
            "human_intervention_note": "offline controlled workers; no human owner in the loop",
            "waiting": 0,
            "internal_waiting": sum(int(d.get("internal_waiting", 0)) for d in details),
            "unjudged_tasks": [d["task_id"] for d in details if not d["judgeable"]],
            "revision_effect": _aggregate_revision(details),
            "resources": resources,
            "cost_per_qualified": cost_per_qualified,
            "cost_per_qualified_reason": cost_reason,
            "task_results": {tid: task_results[tid][group] for tid in task_ids},
        }
        groups_detail[group] = group_detail

    pairwise: dict[str, Any] = {}
    if "B" in groups_detail and "C" in groups_detail:
        pairwise["C_vs_B"] = _pairwise_result("B", "C", task_results, groups_detail)
    if "C" in groups_detail and "D" in groups_detail:
        pairwise["D_vs_C"] = _pairwise_result("C", "D", task_results, groups_detail)

    ranking_blocked: list[str] = []
    if key_events_total == 0:
        ranking_blocked.append("empty_key_denominator")
    for group in groups:
        if not groups_detail[group]["resources"]["cost_known"]:
            ranking_blocked.append(f"unknown_cost:{group}")
        if (groups_detail[group]["resources"].get("missing_required_steps", 0)
                or groups_detail[group]["resources"].get("duplicate_record_keys", 0)):
            ranking_blocked.append(f"incomplete_attempt_records:{group}")
        if groups_detail[group]["unjudged_tasks"]:
            ranking_blocked.append(f"unjudged_tasks:{group}")
    ranking = None
    if not ranking_blocked and groups:
        ordered = sorted(groups, key=lambda g: (groups_detail[g]["key_events_unhandled"],
                                                -groups_detail[g]["qualified_on_time"], g))
        ranking = {"status": "comparable_synthetic_only",
                   "metric": "key_events_unhandled_ascending",
                   "groups": [{"group": g,
                               "key_events_unhandled": groups_detail[g]["key_events_unhandled"],
                               "qualified_on_time": groups_detail[g]["qualified_on_time"]}
                              for g in ordered]}
    return {
        "scoring_version": answers.get("scoring_version", SCORING_VERSION),
        "e03_version": E03_VERSION,
        "pack_id": manifest.get("pack_id"),
        "answers_pack_id": answers.get("pack_id"),
        "answers_sha256": sha256_file(answers_path),
        "tasks_total": tasks_total,
        "events_total": len(set(manifest.get("event_ids", []))),
        "key_events_total": key_events_total,
        "missing_answer_tasks": missing_answer_tasks,
        "groups": groups_detail,
        "pairwise": pairwise,
        "ranking": ranking,
        "ranking_blocked_reasons": ranking_blocked,
        "c_d_initial_snapshot_mismatches": c_d_initial_mismatches,
        "real_trial_protocol_plan": {
            "executed": False,
            "note": "Planning conventions only; R7 performs no real model, network or paid calls.",
            "calls_per_task_planned": {"A": 1, "B": 2, "C": 4, "D": 4},
            "independent_upper_bound_calls_per_task": 10,
            "shared_initial_design_calls_per_task": 8,
            "retry_policy": "retries counted separately with a hard per-task retry cap; unknown cost blocks ranking",
            "budget_formula": "sum over attempts of frozen step cost (tokens/time/calls); enforce per-task cap before extra calls",
            "stop_conditions": [
                "no real call without explicit offline authorization",
                "stop if per-task budget or deadline exhausted",
                "stop ranking if costs unknown or missing items could reverse conclusion",
                "lock minimum acceptable improvement, extra cost and stopping line before any real trial",
            ],
            "current_r7_real_calls": 0,
        },
        "cost_notes": {
            "primary_cost_unit": "simulated tokens",
            "zero_cost_steps": "local deterministic merge and local sealed message copy are zero simulated cost; all worker calls are charged frozen step_cost",
            "bytes_are_not_tokens": True,
            "real_elapsed_ns_reported_separately": True,
        },
        "limits": [
            "Offline synthetic controlled workers only; no real model or human judgment quality is measured.",
            "Synthetic results validate measurement and scoring; they do not establish real organizational benefit.",
        ],
    }


def report_summary(score: dict[str, Any]) -> dict[str, Any]:
    groups_summary: dict[str, Any] = {}
    for group, detail in score.get("groups", {}).items():
        groups_summary[group] = {
            "qualified_on_time": detail["qualified_on_time"],
            "qualified_total": detail["qualified_total"],
            "tasks_total": detail["tasks_total"],
            "key_events_unhandled": detail["key_events_unhandled"],
            "key_event_miss_rate": detail["key_event_miss_rate"],
            "key_event_miss_rate_fraction": detail.get("key_event_miss_rate_fraction"),
            "no_change_false_alarms": detail["no_change_false_alarms"],
            "both_initial_wrong": detail["both_initial_wrong"],
            "disagreement_unresolved": detail["disagreement_unresolved"],
            "aggregation_lost_correct": detail["aggregation_lost_correct"],
            "human_intervention": detail["human_intervention"],
            "waiting": detail["waiting"],
            "unjudged_tasks": detail["unjudged_tasks"],
            "revision_effect": detail["revision_effect"],
            "resources": detail["resources"],
            "cost_per_qualified": detail["cost_per_qualified"],
            "cost_per_qualified_reason": detail["cost_per_qualified_reason"],
        }
    program_sufficient = []
    if "A" in score.get("groups", {}):
        program_sufficient = [
            tid for tid, detail in score["groups"]["A"]["task_results"].items()
            if detail.get("qualified")
        ]
    unqualified_by_group = {
        group: [tid for tid, detail in detail["task_results"].items()
                if not detail.get("qualified")]
        for group, detail in score.get("groups", {}).items()
    }
    return {
        "scoring_version": score.get("scoring_version"),
        "e03_version": score.get("e03_version"),
        "pack_id": score.get("pack_id"),
        "answers_sha256": score.get("answers_sha256"),
        "tasks_total": score.get("tasks_total"),
        "events_total": score.get("events_total"),
        "key_events_total": score.get("key_events_total"),
        "missing_answer_tasks": score.get("missing_answer_tasks"),
        "groups": groups_summary,
        "pairwise": {
            name: {k: v for k, v in data.items() if k != "task_ids"}
            for name, data in score.get("pairwise", {}).items()
        },
        "ranking": score.get("ranking"),
        "ranking_blocked_reasons": score.get("ranking_blocked_reasons"),
        "c_d_initial_snapshot_mismatches": score.get("c_d_initial_snapshot_mismatches", []),
        "real_trial_protocol_plan": score.get("real_trial_protocol_plan"),
        "cost_notes": score.get("cost_notes"),
        "program_sufficient_task_ids": program_sufficient,
        "unqualified_by_group": unqualified_by_group,
        "interpretation": "Offline synthetic controlled-worker results; not evidence of real model or organizational performance.",
        "limits": score.get("limits"),
    }


def render_report_markdown(summary: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("# E03 协作对照离线简报\n")
    lines.append(f"- 题包：`{summary.get('pack_id')}`；独立事件/题数：{summary.get('tasks_total')}；"
                 f"关键事件数：{summary.get('key_events_total')}；判分版本：`{summary.get('scoring_version')}`")
    lines.append("- 结论仅来自受控离线工作器与合成题，不用于断言真实模型或组织收益。\n")
    lines.append("## 分组结果\n")
    lines.append("| 组 | 按期合格 | 关键事件遗漏 | 关键遗漏率 | 无变化误报 | 两人初判同错 | 分歧未决 | 汇总丢正确意见 | 模拟 token | 模拟调用 | 估计/已知消耗 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for group in sorted(summary.get("groups", {})):
        g = summary["groups"][group]
        res = g["resources"]
        cost = g["cost_per_qualified"]
        cost_text = "不可用（" + (g.get("cost_per_qualified_reason") or "") + "）" if cost is None else (
            f"{cost['sim_tokens']} token/合格交付")
        token_text = (str(res['sim_tokens']) if res.get("cost_complete", True)
                      else f"{res['sim_tokens']}（已知下界）")
        lines.append(
            f"| {group} | {g['qualified_on_time']}/{g['tasks_total']} | {g['key_events_unhandled']} | "
            f"{g['key_event_miss_rate'] if g['key_event_miss_rate'] is not None else 'N/A'} | "
            f"{g['no_change_false_alarms']} | {g['both_initial_wrong']} | {g['disagreement_unresolved']} | "
            f"{g['aggregation_lost_correct']} | {token_text} | {res['sim_calls']} | {cost_text} |")
    lines.append("")
    lines.append("说明：合并与本地封存消息复制为零模拟成本，已在配置与记录中单列；真实本机耗时另存于 `scores.json` 的资源明细，不当作 token。\n")
    for group in sorted(summary.get("groups", {})):
        res = summary["groups"][group]["resources"]
        if (res.get("missing_required_steps") or res.get("duplicate_record_keys")
                or res.get("duplicate_conflict_keys") or res.get("known_not_executed_calls")
                or not res.get("cost_complete", True)):
            lines.append(
                f"- {group} 资源账目不完整或存在特殊项：已知下界 token={res.get('sim_tokens')}, "
                f"缺失执行记录={res.get('missing_required_steps', 0)}, "
                f"重复行键={res.get('duplicate_record_keys', 0)}, "
                f"冲突重复键={res.get('duplicate_conflict_keys', 0)}, "
                f"已知未执行调用={res.get('known_not_executed_calls', 0)}；"
                "不据此给出确定单价。")
    lines.append("")
    lines.append("## 修订与配对\n")
    for group in sorted(summary.get("groups", {})):
        rev = summary["groups"][group]["revision_effect"]["total"]
        lines.append(f"- {group} 修订配对：错转对 {rev['wrong_to_correct']}，对转错 {rev['correct_to_wrong']}，"
                     f"都对 {rev['both_correct']}，都错 {rev['both_wrong']}，不可判 {rev['unjudged']}。")
    for name, pair in summary.get("pairwise", {}).items():
        counts = pair.get("counts", {})
        lines.append(f"- {name}：改善 {counts.get('improvement')}，退化 {counts.get('degradation')}，"
                     f"持平都对 {counts.get('tie_both_correct')}，持平都错 {counts.get('tie_both_wrong')}，"
                     f"不可判 {counts.get('unjudged')}。")
    lines.append("")
    lines.append("## 资源与可解释性\n")
    if summary.get("ranking"):
        lines.append(f"- 仅在完整已知成本与可判样本上给出合成排序：{json.dumps(summary['ranking'], ensure_ascii=False)}")
    else:
        lines.append(f"- 不生成排名：{', '.join(summary.get('ranking_blocked_reasons', [])) or '数据不足'}")
    sufficient = summary.get("program_sufficient_task_ids", [])
    lines.append(f"- 程序组已按期合格的题数：{len(sufficient)}/{summary.get('tasks_total')}；"
                 "这些结构化题规则已足够，无需据此外推真实语义题。")
    for group, ids in sorted(summary.get("unqualified_by_group", {}).items()):
        if ids:
            lines.append(f"- {group} 组未合格题：{', '.join(ids)}")
    lines.append("- 不可判、缺答、超时、重复冲突、未知消耗与超限均保留在分母并按明细处理；无人工介入与真实等待步骤。")
    if summary.get("c_d_initial_snapshot_mismatches"):
        lines.append(f"- 检测到 C/D 初判快照不一致：{', '.join(summary['c_d_initial_snapshot_mismatches'])}")
    plan = summary.get("real_trial_protocol_plan", {})
    if plan:
        lines.append(f"- 真实试验计划（未执行，R7 实际调用 {plan.get('current_r7_real_calls')} 次）："
                     f"方案单独运行每题上限 {plan.get('independent_upper_bound_calls_per_task')} 次调用，"
                     f"共享双人初判可降至 {plan.get('shared_initial_design_calls_per_task')} 次；"
                     "重试另计且设硬上限；预算按所有已发生尝试冻结成本累计，预算/期限耗尽即停止；"
                     "成本未知或缺失足以逆转结论时停止排名。开始前须锁定最小可接受改善、额外成本与停止线。")
    lines.append("- 真实试验前仍需：独立未见题包、真实工作器/模型与成本上限、停止线和人工介入记录；本实验不作调用。\n")
    return "\n".join(lines)


def write_score_outputs(score: dict[str, Any], out_dir: Path) -> None:
    if out_dir.exists():
        raise ValueError(f"refusing existing output directory: {out_dir}")
    out_dir.mkdir(parents=True, exist_ok=False)
    summary = report_summary(score)
    write_json(out_dir / "scores.json", score)
    write_json(out_dir / "report.json", summary)
    (out_dir / "report.md").write_text(render_report_markdown(summary), encoding="utf-8")


def replay_run(run_dir: Path, out_dir: Path) -> dict[str, Any]:
    if out_dir.exists():
        raise ValueError(f"refusing existing output directory: {out_dir}")
    manifest, records = _load_run(run_dir)
    _prepare_records(run_dir, records)
    _check_task_delivery_consistency(records)
    _verify_public_index(manifest, records)
    config = manifest.get("config", {})
    issues: list[dict[str, Any]] = []
    checked = 0
    for row in records:
        if not row.get("input_verified"):
            issues.append({"task_id": row.get("task_id"), "group": row.get("group"),
                           "worker_id": row.get("worker_id"), "step": row.get("step"),
                           "issue": "input_integrity"})
            continue
        if row.get("status") != "ok" or not isinstance(row.get("output"), dict):
            continue
        if row.get("fault_injection"):
            continue
        checked += 1
        if row.get("step") == "merge":
            input_obj = row.get("_input_obj") or {}
            reviewer_final = input_obj.get("reviewer_final", {})
            expected_final = {}
            for peer_row in records:
                if (peer_row.get("task_id") == row.get("task_id")
                        and peer_row.get("group") == row.get("group")
                        and peer_row.get("step") in ("self_check", "revision")):
                    expected_final[str(peer_row.get("worker_id"))] = peer_row.get("output")
            if canonical_json(reviewer_final) != canonical_json(expected_final):
                issues.append({"task_id": row.get("task_id"), "group": row.get("group"),
                               "worker_id": row.get("worker_id"), "step": row.get("step"),
                               "issue": "merge_input_mismatch"})
                continue
            worker_ids = sorted(reviewer_final.keys())
            if len(worker_ids) == 2 and all(isinstance(reviewer_final[w], dict) for w in worker_ids):
                expected = merge_reviewer_outputs(reviewer_final[worker_ids[0]],
                                                  reviewer_final[worker_ids[1]])
            else:
                expected = None
        else:
            policy = _worker_policy(config, str(row.get("group")),
                                    str(row.get("worker_id")), str(row.get("step")))
            if row.get("step") in ("self_check", "revision"):
                input_obj = row.get("_input_obj") or {}
                peer_input = input_obj.get("peer_initial") if row.get("group") == "D" else None
                expected = revise_delivery(row["_delivery"], input_obj.get("previous_output"),
                                           peer_input, policy)
            else:
                expected = solve_delivery(row["_delivery"], policy)
        stored = row.get("output")
        same = (isinstance(expected, dict) and isinstance(stored, dict)
                and expected.get("judgment") == stored.get("judgment")
                and expected.get("reason_code") == stored.get("reason_code")
                and sorted(expected.get("citations", [])) == sorted(stored.get("citations", []))
                and expected.get("ratio_pct") == stored.get("ratio_pct"))
        if not same:
            issues.append({"task_id": row.get("task_id"), "group": row.get("group"),
                           "worker_id": row.get("worker_id"), "step": row.get("step"),
                           "issue": "output_mismatch", "expected": expected, "stored": stored})
    report = {"ok": len(issues) == 0, "records_checked": checked,
              "issues": issues, "run_pack_id": manifest.get("pack_id"),
              "replay_reads_answers": False}
    out_dir.mkdir(parents=True, exist_ok=False)
    write_json(out_dir / "replay_report.json", report)
    return report


def _run_cli_json(cmd: list[str], cwd: Path, timeout: int = 180) -> dict[str, Any]:
    proc = subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True, timeout=timeout)
    if proc.returncode != 0:
        raise RuntimeError(f"command failed ({proc.returncode}): {' '.join(cmd)}: {proc.stdout[-500:]} {proc.stderr[-500:]}")
    try:
        return json.loads(proc.stdout)
    except Exception as exc:
        raise RuntimeError(f"invalid JSON from {' '.join(cmd)}: {exc}") from exc


def _summarize_work(work: dict[str, Any]) -> dict[str, Any]:
    ledger = work.get("ledger", {})
    members = {}
    for member in ledger.get("members", []):
        members[str(member.get("member_id"))] = {
            "assignment_id": member.get("assignment_id"),
            "config_id": member.get("config_id"),
            "known_total": member.get("known_total"),
            "attempts": member.get("attempts"),
        }
    return {
        "work_id": work.get("work", {}).get("id") if isinstance(work.get("work"), dict) else work.get("id"),
        "adopted_version": work.get("adopted_version"),
        "adopted_decision_id": work.get("adopted_decision_id"),
        "flow_count": ledger.get("flow_count"),
        "attempt_count": ledger.get("attempt_count"),
        "known_total": ledger.get("known_total"),
        "missing_attempts": ledger.get("missing_attempts"),
        "duplicate_executions": ledger.get("duplicate_executions"),
        "recovery_count": ledger.get("recovery_count"),
        "complete": ledger.get("complete"),
        "members": members,
        "contributions": [
            {"node_id": c.get("node_id"), "member_id": c.get("member_id"),
             "assignment_id": c.get("assignment_id"), "version": c.get("version"),
             "sealed": c.get("sealed")}
            for c in work.get("contributions", [])
        ],
        "adoption_count": len(work.get("adoptions", [])),
        "handoff_status": (work.get("handoff") or {}).get("status") if isinstance(work.get("handoff"), dict) else None,
        "handoff_current_member_id": (work.get("handoff") or {}).get("current_member_id") if isinstance(work.get("handoff"), dict) else None,
        "handoff_owner_member_id": (work.get("handoff") or {}).get("owner_member_id") if isinstance(work.get("handoff"), dict) else None,
        "obligations": [
            {"node_id": o.get("node_id"), "member_id": o.get("member_id"),
             "status": o.get("status")}
            for o in work.get("obligations", [])
        ],
    }


def r6_handoff_costs(continuity_bin: Path, root: Path, out_dir: Path) -> dict[str, Any]:
    if root.exists():
        raise ValueError(f"refusing existing root directory: {root}")
    if out_dir.exists():
        raise ValueError(f"refusing existing output directory: {out_dir}")
    binary = continuity_bin.resolve()
    if not binary.is_file():
        raise ValueError(f"continuity binary not found: {continuity_bin}")
    if not root.parent.exists():
        root.parent.mkdir(parents=True, exist_ok=True)
    run_dir = root.resolve()
    scenario = _run_cli_json([str(binary), "--root", str(run_dir), "--scenario", "handoff", "--json"], root.parent)
    if not scenario.get("ok"):
        raise RuntimeError("handoff scenario did not succeed")
    h_norev_raw = _run_cli_json([str(binary), "query", "--root", str(run_dir), "--work", "H-NOREV", "--json"], root.parent)
    w19_raw = _run_cli_json([str(binary), "query", "--root", str(run_dir), "--work", "W19", "--json"], root.parent)
    incomplete_raw = _run_cli_json([str(binary), "query", "--root", str(run_dir), "--list", "--json"], root.parent)
    h_norev = _summarize_work(h_norev_raw.get("work", {}))
    w19 = _summarize_work(w19_raw.get("work", {}))
    out_dir.mkdir(parents=True, exist_ok=False)
    # Keep compact raw query evidence; handoff scenario output is stored too.
    write_json(out_dir / "h_norev_query.json", h_norev_raw)
    write_json(out_dir / "w19_query.json", w19_raw)
    write_json(out_dir / "incomplete_list.json", incomplete_raw)
    write_json(out_dir / "handoff_scenario.json", scenario)
    delta_tokens = int((w19["known_total"] or 0) - (h_norev["known_total"] or 0))
    base_tokens = int(h_norev["known_total"] or 1)
    relative = Fraction(delta_tokens, base_tokens)
    increment = {
        "attempts": (w19["attempt_count"] or 0) - (h_norev["attempt_count"] or 0),
        "sim_tokens": delta_tokens,
        "flows": (w19["flow_count"] or 0) - (h_norev["flow_count"] or 0),
        "relative_increment": format_ratio(relative),
        "relative_increment_fraction": f"{relative.numerator}/{relative.denominator}",
        "original_retained": {
            "old_rev_m4_present": any(c.get("node_id") == "rev_m4" for c in w19["contributions"]),
            "old_rev_m8_present": any(c.get("node_id") == "rev_m8" for c in w19["contributions"]),
            "original_attempts_retained": (w19["members"].get("M4", {}).get("known_total") == 700
                                           and w19["members"].get("M8", {}).get("known_total") == 500),
            "m4_usage": w19["members"].get("M4", {}).get("known_total"),
            "m8_usage": w19["members"].get("M8", {}).get("known_total"),
            "substitute_usage": w19["members"].get("M30", {}).get("known_total"),
        },
        "w19_not_in_incomplete_list": not any(item.get("work_id") == "W19" for item in incomplete_raw.get("works", [])),
    }
    result = {
        "ok": True,
        "source": "R6 public CLI/query outputs from fresh root",
        "continuity_binary": str(binary),
        "h_norev": h_norev,
        "w19": w19,
        "increment": increment,
        "interpretation": {
            "h_norev": "no revocation: 1 flow, 2 attempts, 1200 simulated tokens, one adoption, no handoff/substitute",
            "w19": "revocation + one successful handoff: 2 flows, 3 attempts, 1600 simulated tokens, one effective adoption; old evidence retained",
            "increment_note": "W19 adds one substitute attempt (400 tokens, one third of base 1200) under the same original materials; same materials with different members/interruption are not two independent quality samples",
            "failure_control": "separate fault_pack/P1-P6 controls are not mixed into this handoff cost comparison",
        },
    }
    write_json(out_dir / "r6_handoff.json", result)
    return result


# ---------------------------------------------------------------------------
# Fault checks and CLI entry point

def _lookup_path(obj: Any, path: str) -> Any:
    current = obj
    for part in path.split("."):
        if isinstance(current, dict):
            if part not in current:
                return None
            current = current[part]
        elif isinstance(current, list):
            try:
                current = current[int(part)]
            except Exception:
                return None
        else:
            return None
    return current


def _check_condition(actual: Any, op: str, expected: Any) -> bool:
    if op == "==":
        return actual == expected
    if op == "!=":
        return actual != expected
    if op == ">=":
        return actual is not None and actual >= expected
    if op == ">":
        return actual is not None and actual > expected
    if op == "<=":
        return actual is not None and actual <= expected
    if op == "<":
        return actual is not None and actual < expected
    if op == "isnull":
        return actual is None
    if op == "notnull":
        return actual is not None
    if op == "nonempty":
        return bool(actual)
    if op == "contains":
        return expected in (actual or [])
    return False


def _evaluate_checks(checks: list[dict[str, Any]], score: dict[str, Any],
                     summary: dict[str, Any]) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for check in checks:
        kind = check.get("kind")
        actual: Any = None
        if kind == "global_metric":
            actual = _lookup_path(summary, str(check.get("metric", "")))
        elif kind == "group_metric":
            actual = _lookup_path(summary.get("groups", {}).get(check.get("group"), {}),
                                  str(check.get("metric", "")))
        elif kind == "group_resource":
            actual = _lookup_path(summary.get("groups", {}).get(check.get("group"), {}).get("resources", {}),
                                  str(check.get("field", "")))
        elif kind == "task_field":
            actual = _lookup_path(
                score.get("groups", {}).get(check.get("group"), {}).get("task_results", {}).get(check.get("task_id"), {}),
                str(check.get("field", "")))
        elif kind == "task_reason":
            reasons = _lookup_path(
                score.get("groups", {}).get(check.get("group"), {}).get("task_results", {}).get(check.get("task_id"), {}),
                "reasons") or []
            actual = check.get("reason") in reasons
            if "op" not in check:
                check = dict(check)
                check["op"] = "=="
                check["value"] = True
        elif kind == "pairwise_metric":
            actual = _lookup_path(score.get("pairwise", {}).get(check.get("pair", "")),
                                  str(check.get("metric", "")))
        passed = _check_condition(actual, str(check.get("op", "==")), check.get("value"))
        results.append({"name": check.get("name", kind), "passed": bool(passed),
                        "actual": actual, "op": check.get("op"),
                        "expected": check.get("value")})
    return results


def run_fault_tests(out_dir: Path) -> dict[str, Any]:
    if out_dir.exists():
        raise ValueError(f"refusing existing output directory: {out_dir}")
    base = Path(__file__).resolve().parent
    fault_pack = base / "fault_pack"
    expected = read_json(fault_pack / "expected.json")
    out_dir.mkdir(parents=True, exist_ok=False)
    run_fault_dir = out_dir / "run_fault"
    score_fault_dir = out_dir / "score_fault"
    run_experiment(fault_pack, run_fault_dir)
    score = score_run(run_fault_dir, fault_pack / "answers.json")
    summary = report_summary(score)
    write_score_outputs(score, score_fault_dir)

    empty_pack = out_dir / "empty_pack"
    empty_pack.mkdir()
    fault_config = read_json(fault_pack / "config.json")
    empty_config = dict(fault_config)
    empty_config["fault_injections"] = []
    write_json(empty_pack / "tasks.json", {"pack_id": "fault_empty", "version": 1, "tasks": []})
    write_json(empty_pack / "answers.json", {"pack_id": "fault_empty",
                                             "scoring_version": SCORING_VERSION, "tasks": {}})
    write_json(empty_pack / "config.json", empty_config)
    run_experiment(empty_pack, out_dir / "run_empty")
    empty_score = score_run(out_dir / "run_empty", empty_pack / "answers.json")
    empty_summary = report_summary(empty_score)
    write_score_outputs(empty_score, out_dir / "score_empty")

    checks = _evaluate_checks(expected.get("checks", []), score, summary)
    empty_checks = _evaluate_checks(expected.get("empty_checks", []), empty_score, empty_summary)
    result = {
        "ok": all(c["passed"] for c in checks) and all(c["passed"] for c in empty_checks),
        "checks": checks,
        "empty_checks": empty_checks,
        "scores_path": str(score_fault_dir / "scores.json"),
        "report_path": str(score_fault_dir / "report.md"),
        "note": "Fault pack is separate from the main collaboration experiment.",
    }
    write_json(out_dir / "fault_results.json", result)
    return result


def main(argv: list[str] | None = None) -> int:
    args = parse_args_json().parse_args(argv)
    try:
        if args.command == "validate-pack":
            info = validate_pack(Path(args.pack))
            print(json.dumps({"ok": True, "pack_id": info["pack_id"],
                              "task_count": info["task_count"],
                              "answer_count": info["answer_count"],
                              "groups": info["groups"]}, ensure_ascii=False))
            return 0
        if args.command == "run":
            result = run_experiment(Path(args.pack), Path(args.out))
            print(json.dumps(result, ensure_ascii=False))
            return 0
        if args.command == "score":
            score = score_run(Path(args.run), Path(args.answers))
            write_score_outputs(score, Path(args.out))
            summary = report_summary(score)
            print(json.dumps({"ok": True, "out": args.out,
                              "tasks_total": summary["tasks_total"],
                              "key_events_total": summary["key_events_total"]},
                             ensure_ascii=False))
            return 0
        if args.command == "replay":
            report = replay_run(Path(args.run), Path(args.out))
            print(json.dumps(report, ensure_ascii=False))
            return 0 if report["ok"] else 1
        if args.command == "r6-handoff":
            result = r6_handoff_costs(Path(args.continuity_bin), Path(args.root), Path(args.out))
            print(json.dumps({"ok": True, "out": args.out,
                              "increment": result["increment"]}, ensure_ascii=False))
            return 0
        if args.command == "fault-tests":
            result = run_fault_tests(Path(args.out))
            print(json.dumps(result, ensure_ascii=False))
            return 0 if result["ok"] else 1
    except Exception as exc:
        die(str(exc), 1)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
