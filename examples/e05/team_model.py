#!/usr/bin/env python3
"""R9 single-event public material calculations and sealed-answer checks.

Only public delegation fields are used by role workers. Analyst and reviewer
use separate extraction/calculation paths (regex + exact Fraction vs clause
scanner + exact Fraction); both return structured evidence, uncertainty and
missing-evidence fields. No fixed answer for the official event is stored.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from pathlib import Path
from typing import Any

ANSWER_SCHEMA = "r9-team-answer-v1"
PACKET_SCHEMA = "r9-public-packet-v1"


def canonical(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_file(path: Any) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed


def parse_time_error(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        return "missing"
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return "invalid_format"
    if parsed.tzinfo is None:
        return "missing_timezone"
    return ""


def _amount_context_gaps(doc_id: str, text: str, expected_unit: str) -> list[str]:
    gaps: list[str] = []
    unit = expected_unit or "万元"
    for marker in re.finditer(r"营业总收入", text):
        tail = text[marker.end():]
        stop = len(tail)
        for index, ch in enumerate(tail):
            if ch in "，,。；;\n":
                stop = index
                break
        tail = tail[:stop].strip()
        prefix = re.match(r"^(?:更新为|更正为|为|是|：|:|\s)+", tail)
        if prefix:
            tail = tail[prefix.end():].strip()
        if not tail or not re.search(r"[0-9]", tail):
            continue
        if re.match(r"^[\-−‒–—]", tail):
            gaps.append(f"negative_amount:{doc_id}")
            continue
        tail = tail.rstrip("。；; ")
        if re.fullmatch(r"([0-9][0-9,]*(?:\.[0-9]+)?)\s*" + re.escape(unit), tail):
            continue
        match = re.match(r"^([0-9][0-9,]*(?:\.[0-9]+)?)\s*(.*)$", tail)
        if match:
            suffix = match.group(2).strip()
            if not suffix:
                gaps.append(f"missing_unit:{doc_id}")
            else:
                gaps.append(f"unit_mismatch:{doc_id}:{suffix[:24]}")
        else:
            gaps.append(f"invalid_amount_context:{doc_id}:{tail[:32]}")
    return gaps


def material_structure_gaps(delegation: dict[str, Any]) -> list[str]:
    """Validate limited material facts that can affect the current decision.

    Time/availability metadata is checked for all documents; content, units,
    publication contradictions and provenance of a future not-yet-acquired
    document do not alter the current decision. Visible/acquired documents
    get strict amount-context, source and target validation.
    """
    gaps: list[str] = []
    as_of = parse_time(delegation.get("as_of"))
    as_of_error = parse_time_error(delegation.get("as_of"))
    if as_of is None:
        gaps.append("invalid_as_of:" + (as_of_error or "invalid"))
    unit = str(delegation.get("unit") or "").strip()
    if not unit:
        gaps.append("missing_unit")
    documents = delegation.get("documents")
    if not isinstance(documents, list):
        return sorted(dict.fromkeys(gaps + ["documents_missing"]))
    ids: list[str] = []
    visible_docs: list[tuple[dict[str, Any], str]] = []
    for doc in documents:
        if not isinstance(doc, dict):
            gaps.append("invalid_document_entry")
            continue
        doc_id = str(doc.get("id") or "")
        if not doc_id:
            gaps.append("missing_document_id")
        elif doc_id in ids:
            gaps.append(f"duplicate_document_id:{doc_id}")
        else:
            ids.append(doc_id)
        available_error = parse_time_error(doc.get("available_at"))
        available = parse_time(doc.get("available_at"))
        if available is None:
            gaps.append(f"invalid_available_at:{doc_id}:{available_error or 'invalid'}")
            continue
        if as_of is not None and available > as_of:
            # Valid future acquisition: not yet available; its body/date/unit
            # cannot alter the current decision.
            continue
        visible_docs.append((doc, doc_id))
    visible_originals: set[str] = set()
    for doc, doc_id in visible_docs:
        kind = str(doc.get("kind") or "")
        if kind not in ("original", "correction", "repost", "side_info"):
            gaps.append(f"invalid_document_kind:{doc_id or '?'}")
        if kind == "original":
            visible_originals.add(doc_id)
        source = str(doc.get("source") or "").strip()
        if kind in ("original", "correction") and not source:
            gaps.append(f"missing_document_source:{doc_id}")
        published_raw = doc.get("published_on")
        published = None
        if not isinstance(published_raw, str) or not published_raw.strip():
            gaps.append(f"invalid_published_on:{doc_id}")
        else:
            try:
                published = datetime.fromisoformat(published_raw).date()
            except ValueError:
                gaps.append(f"invalid_published_on:{doc_id}")
        available = parse_time(doc.get("available_at"))
        if as_of is not None and published is not None and published > as_of.date():
            gaps.append(f"published_after_as_of:{doc_id}")
        if available is not None and published is not None and available.date() < published:
            gaps.append(f"available_before_published:{doc_id}")
        if kind in ("original", "correction"):
            gaps.extend(_amount_context_gaps(doc_id, str(doc.get("text") or ""), unit))
    prior = delegation.get("prior")
    prior_source = str(prior.get("source") or "").strip() if isinstance(prior, dict) else ""
    if isinstance(prior, dict) and prior.get("judgment"):
        if not prior_source:
            gaps.append("missing_prior_source")
        elif prior_source not in visible_originals:
            gaps.append(f"invalid_prior_source:{prior_source}")
    for doc, doc_id in visible_docs:
        if str(doc.get("kind") or "") != "correction":
            continue
        target = str(doc.get("replaces") or "").strip()
        if not target:
            gaps.append(f"missing_correction_target:{doc_id}")
        elif target not in visible_originals:
            gaps.append(f"invalid_correction_target:{doc_id}:{target}")
        elif prior_source and target != prior_source:
            gaps.append(f"correction_not_for_prior_source:{doc_id}:{target}")
    return sorted(dict.fromkeys(gaps))

def visible_documents(delegation: dict[str, Any]) -> list[dict[str, Any]]:
    as_of = parse_time(delegation.get("as_of"))
    visible: list[dict[str, Any]] = []
    for document in delegation.get("documents", []):
        if not isinstance(document, dict):
            continue
        available = parse_time(document.get("available_at"))
        if as_of is not None and available is not None and available > as_of:
            continue
        visible.append(document)
    return visible


def public_view(delegation: dict[str, Any],
                documents: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "work_id": delegation.get("work_id"),
        "as_of": delegation.get("as_of"),
        "mandate": delegation.get("mandate"),
        "threshold_pct": delegation.get("threshold_pct"),
        "unit": delegation.get("unit"),
        "documents": [
            {
                "id": d.get("id"), "published_on": d.get("published_on"),
                "available_at": d.get("available_at"), "source": d.get("source"),
                "kind": d.get("kind"), "replaces": d.get("replaces"),
                "text": d.get("text"),
            }
            for d in documents
        ],
    }


def public_input_sha256(delegation: dict[str, Any]) -> str:
    return sha256_text(canonical(public_view(delegation, visible_documents(delegation))))


def packet_for_role(delegation: dict[str, Any], role: str,
                    member_id: str) -> dict[str, Any]:
    docs = visible_documents(delegation)
    view = public_view(delegation, docs)
    return {
        "schema": PACKET_SCHEMA,
        "role": role,
        "member_id": member_id,
        "work_id": view["work_id"],
        "as_of": view["as_of"],
        "mandate": view["mandate"],
        "threshold_pct": view["threshold_pct"],
        "unit": view["unit"],
        "public_input_sha256": sha256_text(canonical(view)),
        "documents": view["documents"],
    }


def parse_fraction(value: Any) -> Fraction:
    if isinstance(value, bool) or value is None:
        raise ValueError("not a number")
    if isinstance(value, Fraction):
        return value
    if isinstance(value, (int, float, Decimal)):
        return Fraction(str(value))
    text = str(value).strip().replace(",", "")
    if not text:
        raise ValueError("empty number")
    return Fraction(Decimal(text))


def format_fraction(value: Fraction, decimals: int = 2) -> str:
    negative = value < 0
    value = abs(value)
    scale = 10 ** decimals
    scaled = value * scale
    quotient, remainder = divmod(scaled.numerator, scaled.denominator)
    if remainder * 2 >= scaled.denominator:
        quotient += 1
    integer, fraction = divmod(quotient, scale)
    text = f"{integer}.{fraction:0{decimals}d}"
    return ("-" if negative else "") + text


def ratio_percent(base: Fraction, current: Fraction) -> Fraction:
    return (current - base) / base * Fraction(100, 1)


def collect_uncertainties(documents: list[dict[str, Any]]) -> list[str]:
    notes: list[str] = []
    for document in documents:
        for sentence in re.split(r"[。]", str(document.get("text") or "")):
            clean = sentence.strip()
            if clean and ("未经审计" in clean or "年报" in clean):
                if clean not in notes:
                    notes.append(clean)
    return notes


def order_citations(documents: list[dict[str, Any]], ids: list[str]) -> list[str]:
    order = {str(d.get("id")): i for i, d in enumerate(documents)}
    return sorted(dict.fromkeys(i for i in ids if i), key=lambda x: (order.get(x, 999), x))


def extract_analyst_fields(documents: list[dict[str, Any]]) -> dict[str, Any]:
    """Analyst method: prose regex extraction with exact Fraction arithmetic."""
    base_values: list[tuple[Fraction, str]] = []
    original_currents: list[tuple[Fraction, str]] = []
    correction_currents: list[tuple[Fraction, str]] = []
    correction_seen = False
    doc_of: dict[str, str] = {}
    for document in documents:
        doc_id = str(document.get("id") or "")
        text = str(document.get("text") or "")
        kind = str(document.get("kind") or "")
        base_match = re.search(
            r"(?:2023年同期|上年同期)[^0-9。，,；;\n]{0,40}([0-9][0-9,]*(?:\.[0-9]+)?)", text)
        if base_match:
            try:
                base_values.append((parse_fraction(base_match.group(1)), doc_id))
            except InvalidOperation:
                pass
        is_correction = kind == "correction" or "更正" in text
        if is_correction:
            correction_seen = True
            match = re.search(
                r"更正[^。]*?2024年度?[^。]*?营业总收入[^0-9。，,；;\n]{0,20}([0-9][0-9,]*(?:\.[0-9]+)?)",
                text)
            if match:
                try:
                    correction_currents.append((parse_fraction(match.group(1)), doc_id))
                except InvalidOperation:
                    pass
        else:
            match = re.search(
                r"2024年度?[^。]*?营业总收入[^0-9。，,；;\n]{0,20}([0-9][0-9,]*(?:\.[0-9]+)?)", text)
            if match:
                try:
                    original_currents.append((parse_fraction(match.group(1)), doc_id))
                except InvalidOperation:
                    pass
        doc_of[doc_id] = text
    missing: list[str] = []
    if not base_values:
        base = None
        base_doc = ""
        missing.append("missing_base")
    else:
        distinct = {value for value, _ in base_values}
        if len(distinct) > 1:
            base = None
            base_doc = ""
            missing.append("ambiguous_base")
        else:
            base, base_doc = base_values[0]
    current_values = correction_currents if correction_seen else original_currents
    if not current_values:
        current = None
        current_doc = ""
        missing.append("missing_current")
    else:
        distinct = {value for value, _ in current_values}
        if len(distinct) > 1:
            current = None
            current_doc = ""
            missing.append("ambiguous_current")
        else:
            current, current_doc = current_values[0]
    return {
        "base": base, "current": current,
        "base_doc": base_doc, "current_doc": current_doc,
        "missing": missing, "correction_seen": correction_seen,
        "citations_seen": [base_doc] + ([current_doc] if current_doc else []),
    }


def _clause_amount(segment: str) -> Fraction | None:
    """Return the amount after '营业总收入' in a clause, ignoring year digits."""
    marker = segment.find("营业总收入")
    if marker < 0:
        return None
    tail = segment[marker + len("营业总收入"):]
    match = re.search(r"[^0-9]{0,20}([0-9][0-9,]*(?:\.[0-9]+)?)", tail)
    if not match:
        return None
    try:
        return parse_fraction(match.group(1))
    except (InvalidOperation, ValueError):
        return None


def extract_reviewer_fields(documents: list[dict[str, Any]]) -> dict[str, Any]:
    """Reviewer method: clause scanner with explicit exclusion clauses."""
    base_values: list[tuple[Fraction, str]] = []
    original_currents: list[tuple[Fraction, str]] = []
    correction_currents: list[tuple[Fraction, str]] = []
    correction_seen = False
    for document in documents:
        doc_id = str(document.get("id") or "")
        text = str(document.get("text") or "")
        kind = str(document.get("kind") or "")
        segments = re.split(r"[，,。；;\n]", text)
        is_correction = kind == "correction" or "更正" in text
        if is_correction:
            correction_seen = True
        for segment in segments:
            clean = segment.strip()
            if not clean:
                continue
            if any(skip in clean for skip in (
                    "较原快报", "下调", "营业利润", "同比增加", "增长")):
                continue
            if "2023年同期" in clean or "上年同期" in clean:
                marker = clean.find("营业总收入")
                if marker >= 0:
                    tail = clean[marker + len("营业总收入"):]
                    match = re.search(r"[^0-9]{0,15}([0-9][0-9,]*(?:\.[0-9]+)?)", tail)
                    if match:
                        try:
                            base_values.append((parse_fraction(match.group(1)), doc_id))
                        except (InvalidOperation, ValueError):
                            pass
                continue
            if "2024" in clean and "营业总收入" in clean:
                amount = _clause_amount(clean)
                if amount is not None:
                    if is_correction:
                        correction_currents.append((amount, doc_id))
                    else:
                        original_currents.append((amount, doc_id))
    missing: list[str] = []
    if not base_values:
        base = None
        base_doc = ""
        missing.append("missing_base")
    else:
        distinct = {value for value, _ in base_values}
        if len(distinct) > 1:
            base = None
            base_doc = ""
            missing.append("ambiguous_base")
        else:
            base, base_doc = base_values[0]
    current_values = correction_currents if correction_seen else original_currents
    if not current_values:
        current = None
        current_doc = ""
        missing.append("missing_current")
    else:
        distinct = {value for value, _ in current_values}
        if len(distinct) > 1:
            current = None
            current_doc = ""
            missing.append("ambiguous_current")
        else:
            current, current_doc = current_values[0]
    return {
        "base": base, "current": current,
        "base_doc": base_doc, "current_doc": current_doc,
        "missing": missing, "correction_seen": correction_seen,
        "citations_seen": [base_doc] + ([current_doc] if current_doc else []),
    }


def _format_amount(value: Fraction | None) -> str | None:
    if value is None:
        return None
    # Preserve exact decimal representation when denominator is power of ten.
    if value.denominator == 1:
        return str(value.numerator)
    text = format_fraction(value, decimals=6).rstrip("0").rstrip(".")
    return text


def build_answer(packet: dict[str, Any], fields: dict[str, Any],
                 method: str) -> dict[str, Any]:
    documents = packet.get("documents", [])
    base = fields.get("base")
    current = fields.get("current")
    base_doc = fields.get("base_doc") or ""
    current_doc = fields.get("current_doc") or ""
    missing = list(fields.get("missing") or [])
    uncertainties = collect_uncertainties(documents)
    threshold: Fraction | None = None
    threshold_raw = packet.get("threshold_pct")
    try:
        if threshold_raw is not None:
            threshold = parse_fraction(threshold_raw)
    except (InvalidOperation, ValueError):
        threshold = None
    if threshold is None:
        missing.append("missing_threshold")
    if base is not None and base <= 0:
        missing.append("invalid_base")
    citations = order_citations(documents, [base_doc, current_doc])
    answer: dict[str, Any] = {
        "schema": ANSWER_SCHEMA,
        "work_id": packet.get("work_id"),
        "public_input_sha256": packet.get("public_input_sha256"),
        "role": packet.get("role"),
        "member_id": packet.get("member_id"),
        "judgment": "insufficient",
        "ratio_pct": None,
        "base_amount": _format_amount(base),
        "current_amount": _format_amount(current),
        "base_citation": base_doc or None,
        "current_citation": current_doc or None,
        "citations": citations,
        "threshold_pct": str(threshold_raw) if threshold_raw is not None else None,
        "basis": "",
        "uncertainties": uncertainties,
        "missing_evidence": sorted(dict.fromkeys(missing)),
        "calculation_method": method,
    }
    if missing or base is None or current is None or threshold is None or base <= 0:
        answer["basis"] = (
            "现有材料不足以按统一口径计算同比增幅；缺口："
            + ", ".join(answer["missing_evidence"] or ["missing_comparable_evidence"])
            + "。未进行投资建议。"
        )
        return answer
    ratio = ratio_percent(base, current)
    ratio_display = format_fraction(ratio, 2)
    judgment = "meets" if ratio >= threshold else "below"
    answer.update({
        "judgment": judgment,
        "ratio_pct": ratio_display,
        "basis": (
            f"基数采用{base_doc}的{_format_amount(base)}万元，本期采用{current_doc}的"
            f"{_format_amount(current)}万元；未舍入同比{format_fraction(ratio, 6)}%"
            f"{'达到' if judgment == 'meets' else '未达到'}{_format_amount(threshold)}%阈值，"
            f"显示两位小数为{ratio_display}%。未将相对原快报的下调幅度或营业利润增幅当作同比。"
        ),
    })
    return answer


def answer_for_packet(packet: dict[str, Any]) -> dict[str, Any]:
    role = packet.get("role")
    documents = packet.get("documents", [])
    method = ("analyst_regex_fraction" if role == "analyst" else
              "reviewer_clause_fraction" if role == "reviewer" else "")
    if not method:
        raise ValueError(f"unsupported worker role: {role}")
    fact_gaps = material_structure_gaps(packet)
    if fact_gaps:
        fields = {"base": None, "current": None, "base_doc": "", "current_doc": "",
                  "missing": fact_gaps, "correction_seen": False, "citations_seen": []}
        return build_answer(packet, fields, method)
    if role == "analyst":
        return build_answer(packet, extract_analyst_fields(documents), method)
    return build_answer(packet, extract_reviewer_fields(documents), method)


def reference_evidence(delegation: dict[str, Any]) -> dict[str, Any]:
    """Lead-side evidence check: run both independent extraction paths on public docs."""
    packet = packet_for_role(delegation, "reference", "lead")
    documents = packet["documents"]
    fact_gaps = material_structure_gaps(delegation)
    if fact_gaps:
        return {
            "packet": packet,
            "documents": documents,
            "analyst_reference": None,
            "reviewer_reference": None,
            "agree": False,
            "reference": None,
            "gaps": fact_gaps,
            "material_gaps": fact_gaps,
        }
    fields_a = extract_analyst_fields(documents)
    fields_r = extract_reviewer_fields(documents)
    answer_a = build_answer({**packet, "role": "analyst", "member_id": "lead_ref_analyst"},
                            fields_a, "analyst_regex_fraction")
    answer_r = build_answer({**packet, "role": "reviewer", "member_id": "lead_ref_reviewer"},
                            fields_r, "reviewer_clause_fraction")
    keys = ("judgment", "ratio_pct", "base_amount", "current_amount",
            "base_citation", "current_citation", "citations", "missing_evidence")
    agree = all(answer_a.get(k) == answer_r.get(k) for k in keys)
    gaps: list[str] = []
    if not agree:
        gaps.append("source_parser_disagreement")
    return {
        "packet": packet,
        "documents": documents,
        "analyst_reference": answer_a,
        "reviewer_reference": answer_r,
        "agree": agree,
        "reference": answer_a if agree else None,
        "gaps": gaps,
    }


def validate_answer_against_reference(answer: Any,
                                      packet: dict[str, Any],
                                      reference: dict[str, Any]) -> list[str]:
    reasons: list[str] = []
    if not isinstance(answer, dict):
        return ["invalid_answer_schema"]
    if answer.get("schema") != ANSWER_SCHEMA:
        reasons.append("invalid_answer_schema")
    if answer.get("work_id") != packet.get("work_id"):
        reasons.append("work_id_mismatch")
    if answer.get("public_input_sha256") != packet.get("public_input_sha256"):
        reasons.append("input_hash_mismatch")
    if answer.get("role") != packet.get("role"):
        reasons.append("role_mismatch")
    if answer.get("member_id") != packet.get("member_id"):
        reasons.append("member_mismatch")
    if answer.get("missing_evidence"):
        reasons.append("answer_missing_evidence:" + ",".join(map(str, answer["missing_evidence"])))
    if reference.get("judgment") == "insufficient":
        return reasons
    # Required displayed result fields.
    for field in ("judgment", "ratio_pct", "base_amount", "current_amount",
                  "base_citation", "current_citation", "citations"):
        if answer.get(field) in (None, ""):
            reasons.append(f"missing_{field}")
    if answer.get("judgment") != reference.get("judgment"):
        reasons.append("judgment_mismatch")
    ratio_pct = answer.get("ratio_pct")
    if not isinstance(ratio_pct, str) or not re.fullmatch(r"-?[0-9]+\.[0-9]{2}", ratio_pct):
        reasons.append("ratio_not_two_decimals")
    elif ratio_pct != reference.get("ratio_pct"):
        reasons.append("ratio_mismatch")
    for field in ("base_amount", "current_amount"):
        try:
            got = parse_fraction(answer.get(field)) if answer.get(field) is not None else None
            want = parse_fraction(reference.get(field)) if reference.get(field) is not None else None
        except (InvalidOperation, ValueError):
            reasons.append(field + "_invalid")
            continue
        if got != want:
            reasons.append(field + "_mismatch")
    if answer.get("base_citation") != reference.get("base_citation"):
        reasons.append("base_citation_mismatch")
    if answer.get("current_citation") != reference.get("current_citation"):
        reasons.append("current_citation_mismatch")
    answer_citations = answer.get("citations")
    if not isinstance(answer_citations, list) or set(answer_citations) != set(reference.get("citations", [])):
        reasons.append("citation_set_mismatch")
    return sorted(dict.fromkeys(reasons))
