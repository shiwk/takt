#!/usr/bin/env python3
"""R9 single-event minimal research team practice.

Runs analyst and independent reviewer local deterministic workers through the
real Takt controller/runner and Capsule ProcessAgentRuntime, seals each actual
artifact and controller attempt, applies a deterministic lead adoption rule,
and writes machine-readable records plus a one-page owner brief.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import team_model  # noqa: E402

STATE_SCHEMA = "r9-team-state-v1"
REPORT_SCHEMA = "r9-team-report-v1"
SEALED_SCHEMA = "r9-sealed-responses-v1"
DEFAULT_DELEGATION = HERE / "delegation.json"
DEFAULT_WORKER = HERE / "team_worker.py"
ROLE_ORDER = ("analyst", "reviewer")


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f".tmp.{os.getpid()}")
    with temporary.open("w", encoding="utf-8") as handle:
        handle.write(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f".tmp.{os.getpid()}")
    with temporary.open("wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def safe_token(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in value)


class TaktHarness:
    """Minimal public-interface driver for real Takt controller/runner/Capsule."""

    def __init__(self, controller_bin: Path, runner_bin: Path, worker: Path,
                 work_dir: Path) -> None:
        self.controller_bin = Path(controller_bin)
        self.runner_bin = Path(runner_bin)
        self.worker = Path(worker)
        self.work = Path(work_dir)
        self.work.mkdir(parents=True, exist_ok=True)
        (self.work / "artifacts").mkdir(exist_ok=True)
        (self.work / "prompts").mkdir(exist_ok=True)
        self.controller_proc: subprocess.Popen[str] | None = None
        self.runner_proc: subprocess.Popen[str] | None = None
        self.port = 0
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self.runner_id = "r9-local-runner"

    def request(self, method: str, path: str, body: Any = None,
                content_type: str = "application/json") -> tuple[int, str]:
        data = None
        if body is not None:
            if isinstance(body, (dict, list)):
                data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            elif isinstance(body, str):
                data = body.encode("utf-8")
            else:
                data = bytes(body)
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, method=method,
            headers={"Content-Type": content_type} if data is not None else {})
        try:
            with self.opener.open(request, timeout=20) as response:
                return response.status, response.read().decode("utf-8")
        except urllib.error.HTTPError as error:
            return error.code, error.read().decode("utf-8", errors="replace")

    def start(self) -> None:
        self.port = free_port()
        cmd = [
            str(self.controller_bin), "--host", "127.0.0.1", "--port", str(self.port),
            "--store", "sqlite", "--db", str(self.work / "state.sqlite"),
            "--artifact-dir", str(self.work / "artifacts"),
            "--max-concurrency", "2", "--max-attempts", "1",
            "--lease-seconds", "4", "--tick-ms", "20", "--retry-backoff-ms", "20",
        ]
        self.controller_proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        deadline = time.time() + 10
        while time.time() < deadline:
            if self.controller_proc.poll() is not None:
                err = self.controller_proc.stderr.read() if self.controller_proc.stderr else ""
                raise RuntimeError(f"controller exited: {err[:300]}")
            try:
                status, _ = self.request("GET", "/v1/health")
                if status == 200:
                    break
            except Exception:
                pass
            time.sleep(0.05)
        else:
            raise RuntimeError("controller did not become healthy")
        runner_cmd = [
            str(self.runner_bin), "--controller-host", "127.0.0.1",
            "--controller-port", str(self.port), "--id", self.runner_id,
            "--slots", "2", "--lease-seconds", "4", "--poll-ms", "30",
            "--runtime", "capsule", "--capability", "sandbox:read-only",
            "--capability", "network:none", "--capsule-worker", str(self.worker),
            "--capsule-timeout", "30", "--artifact-store", "controller",
            "--prompt-dir", str(self.work / "prompts"),
        ]
        self.runner_proc = subprocess.Popen(
            runner_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        deadline = time.time() + 10
        while time.time() < deadline:
            if self.runner_proc.poll() is not None:
                err = self.runner_proc.stderr.read() if self.runner_proc.stderr else ""
                raise RuntimeError(f"runner exited: {err[:300]}")
            status, body = self.request("GET", "/v1/runners")
            if status == 200:
                try:
                    if any(item.get("id") == self.runner_id
                           for item in json.loads(body).get("runners", [])):
                        return
                except json.JSONDecodeError:
                    pass
            time.sleep(0.05)
        raise RuntimeError("runner did not register")

    def stop(self) -> None:
        for proc in (self.runner_proc, self.controller_proc):
            if proc is None:
                continue
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        self.runner_proc = None
        self.controller_proc = None

    def flow_detail(self, flow_id: str) -> dict[str, Any]:
        status, body = self.request("GET", "/v1/flows/" + flow_id)
        if status != 200:
            raise RuntimeError(f"flow detail failed: {status} {body[:200]}")
        return json.loads(body)

    def lookup_flow(self, idempotency_key: str) -> str | None:
        status, body = self.request(
            "GET", "/v1/flows?key=" + urllib.parse.quote(idempotency_key, safe=""))
        if status != 200:
            return None
        try:
            return json.loads(body).get("id")
        except json.JSONDecodeError:
            return None

    def submit_role_flow(self, role: str, work_id: str, input_sha: str,
                         prompt_bytes: bytes, idempotency_key: str) -> str:
        artifact_key = (f"r9/{safe_token(work_id)}/{safe_token(input_sha[:16])}/"
                        f"{safe_token(role)}.json")
        status, upload = self.request(
            "PUT", "/v1/artifacts/" + artifact_key, prompt_bytes, "application/json")
        if status != 200:
            raise RuntimeError(f"prompt upload failed: {status} {upload[:200]}")
        flow_body = {
            "idempotency_key": idempotency_key,
            "flow": {
                "name": f"r9-{work_id}-{role}",
                "nodes": [{"id": "node", "agent_id": "local-worker",
                           "input_uri": "artifact://" + artifact_key}],
            },
            "agents": [{
                "id": "local-worker", "runtime": "capsule", "model": "local-deterministic",
                "prompt_ref": "artifact://" + artifact_key,
                "policy": {"sandbox": "read-only", "network": "none", "tools": [],
                           "max_turns": 1, "wall_seconds": 20,
                           "max_children": 0, "max_depth": 0},
            }],
        }
        status, body = self.request("POST", "/v1/flows", flow_body)
        if status not in (200, 201):
            raise RuntimeError(f"flow submit failed: {status} {body[:200]}")
        flow_id = json.loads(body).get("id")
        if not flow_id:
            raise RuntimeError("flow submit returned no id")
        return str(flow_id)

    def wait_flow(self, flow_id: str, timeout: float = 30.0) -> dict[str, Any]:
        started = time.time()
        detail: dict[str, Any] = {}
        status_value = "unknown"
        while time.time() - started < timeout:
            detail = self.flow_detail(flow_id)
            status_value = str(detail.get("flow", {}).get("status", "unknown"))
            if status_value in ("succeeded", "failed", "canceled"):
                break
            time.sleep(0.03)
        else:
            raise RuntimeError(f"flow timeout: {flow_id} status={status_value}")
        job = (detail.get("jobs") or [{}])[0]
        result_raw = b""
        result_uri = str(job.get("result_uri") or "")
        if result_uri.startswith("artifact://"):
            key = result_uri[len("artifact://"):]
            code, body = self.request(
                "GET", "/v1/artifacts/" + urllib.parse.quote(key, safe="/"))
            if code == 200:
                result_raw = body.encode("utf-8")
        return {
            "flow_id": flow_id, "status": status_value,
            "elapsed_seconds": round(time.time() - started, 4),
            "flow": detail.get("flow"), "job": job,
            "error": str(job.get("error") or ""),
            "result_uri": result_uri, "result_raw": result_raw,
        }

    def usage(self, flow_id: str) -> dict[str, Any]:
        status, body = self.request("GET", "/v1/flows/" + flow_id + "/usage")
        if status != 200:
            return {"error": f"usage query failed: {status}"}
        return json.loads(body)


def appointments_of(delegation: dict[str, Any]) -> dict[str, str]:
    raw = delegation.get("appointments")
    if not isinstance(raw, dict):
        return {}
    return {role: str(raw.get(role) or "") for role in ("lead", "analyst", "reviewer")}


def revoked_members(delegation: dict[str, Any]) -> list[str]:
    items = delegation.get("revocations") or delegation.get("revoked_members") or []
    if not isinstance(items, list):
        return []
    revoked: list[str] = []
    for item in items:
        if isinstance(item, str) and item:
            revoked.append(item)
        elif isinstance(item, dict):
            member = item.get("member_id") or item.get("member") or item.get("id")
            if isinstance(member, str) and member:
                revoked.append(member)
    return sorted(set(revoked))


def max_attempts_of(delegation: dict[str, Any]) -> int:
    budget = delegation.get("budget")
    if not isinstance(budget, dict):
        return 0
    value = budget.get("max_attempts")
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return value


def precheck_delegation(delegation: dict[str, Any]) -> dict[str, Any]:
    appointments = appointments_of(delegation)
    missing_roles = [role for role, member in appointments.items() if not member]
    if missing_roles:
        return {"status": "blocked", "gaps": ["invalid_appointments:" + ",".join(missing_roles)]}
    if len(set(appointments.values())) != len(appointments):
        return {"status": "blocked", "gaps": ["role_conflict"]}
    revoked = revoked_members(delegation)
    conflict = sorted(set(appointments.values()) & set(revoked))
    if conflict:
        return {"status": "blocked", "gaps": ["role_revoked:" + ",".join(conflict)]}
    if max_attempts_of(delegation) < 2:
        return {"status": "blocked", "gaps": ["insufficient_budget"]}
    fact_gaps = team_model.material_structure_gaps(delegation)
    if fact_gaps:
        return {"status": "blocked", "gaps": fact_gaps}
    visible = team_model.visible_documents(delegation)
    correction_docs = [d for d in visible if str(d.get("kind") or "") == "correction"]
    if not correction_docs:
        return {"status": "prior_retained", "gaps": ["correction_not_available"],
                "visible_documents": visible}
    return {"status": "ready", "gaps": [], "visible_documents": visible}


def state_file(out_dir: Path) -> Path:
    return out_dir / "work_state.json"


def load_state(out_dir: Path) -> dict[str, Any]:
    path = state_file(out_dir)
    if not path.is_file():
        raise ValueError(f"work state not found: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def save_state(out_dir: Path, state: dict[str, Any]) -> None:
    state["updated_at"] = now_iso()
    write_json(state_file(out_dir), state)


def early_decision(status: str, gaps: list[str],
                   delegation: dict[str, Any]) -> dict[str, Any]:
    prior = copy.deepcopy(delegation.get("prior") or {})
    if status == "prior_retained":
        reason = "截至 as_of，组织尚未取得有效更正材料；保留原判断及原时间来源，未启动新核查。"
        prior_status = "retained"
        marker_value = prior.get("judgment")
        marker_updated = False
        owner = False
        next_condition = "取得有效更正材料后重新登记核查；公开但未取得的材料不投递。"
    else:
        reason = "岗位配置、授权或核查预算不满足独立双人核查条件，停止且未启动任何核查步骤。"
        prior_status = "pending_review" if "insufficient_budget" in gaps else "unchanged"
        marker_value = "pending_review" if "insufficient_budget" in gaps else prior.get("judgment")
        marker_updated = False
        owner = True
        next_condition = "由负责人/所有者确认岗位授权与预算后重新登记；不得跳过独立复核。"
    return {
        "status": status,
        "adopted_judgment": None,
        "adopted_ratio_pct": None,
        "adopted_citations": [],
        "prior": prior,
        "prior_status": prior_status,
        "reason": reason,
        "gaps": sorted(set(gaps)),
        "tracking_marker": {
            "name": "r9_internal_tracking_marker",
            "previous": prior.get("judgment"),
            "current": marker_value,
            "updated": marker_updated,
        },
        "owner_intervention_required": owner,
        "next_review_condition": next_condition,
    }


def initialize_state(out_dir: Path, delegation_path: Path, worker: Path) -> dict[str, Any]:
    raw = delegation_path.read_bytes()
    delegation = json.loads(raw.decode("utf-8"))
    if not isinstance(delegation, dict) or not delegation.get("work_id"):
        raise ValueError("delegation must be an object with work_id")
    out_dir.mkdir(parents=True, exist_ok=False)
    sealed_dir = out_dir / "sealed"
    sealed_dir.mkdir(parents=True)
    copy_path = sealed_dir / "delegation.json"
    copy_path.write_bytes(raw)
    public_sha = team_model.public_input_sha256(delegation)
    check = precheck_delegation(delegation)
    roles = {}
    appointments = appointments_of(delegation)
    for role in ROLE_ORDER:
        roles[role] = {
            "role": role,
            "member_id": appointments.get(role, ""),
            "status": "not_started",
            "attempts_used": 0,
        }
    state: dict[str, Any] = {
        "schema": STATE_SCHEMA,
        "work_id": str(delegation.get("work_id")),
        "input_version": f"{delegation.get('work_id')}:{public_sha[:12]}",
        "delegation_source_path": str(delegation_path),
        "delegation_copy_path": "sealed/delegation.json",
        "delegation_sha256": hashlib.sha256(raw).hexdigest(),
        "public_input_sha256": public_sha,
        "appointments": appointments,
        "budget_max_attempts": max_attempts_of(delegation),
        "prior": copy.deepcopy(delegation.get("prior") or {}),
        "status": "initializing",
        "gaps": [],
        "attempts_used": 0,
        "roles": roles,
        "decision": None,
        "events": [],
        "worker_path": str(worker),
        "created_at": now_iso(),
        "updated_at": now_iso(),
    }
    state["events"].append({"at": now_iso(), "event": "state_initialized"})
    if check["status"] in ("blocked", "prior_retained"):
        state["status"] = check["status"]
        state["decision"] = early_decision(check["status"], check["gaps"], delegation)
        state["gaps"] = check["gaps"]
        state["events"].append({"at": now_iso(), "event": "precheck_stopped",
                                "status": check["status"], "gaps": check["gaps"]})
    else:
        state["status"] = "in_progress"
        state["visible_document_ids"] = [str(d.get("id")) for d in check["visible_documents"]]
    save_state(out_dir, state)
    write_sealed_responses(out_dir, state)
    return state


def write_sealed_responses(out_dir: Path, state: dict[str, Any]) -> None:
    responses = []
    for role in ROLE_ORDER:
        info = state["roles"].get(role, {})
        if info.get("status") != "sealed":
            continue
        responses.append({
            "work_id": state["work_id"],
            "role": role,
            "member_id": info.get("member_id"),
            "attempt_id": info.get("attempt_id"),
            "flow_id": info.get("flow_id"),
            "job_id": info.get("job_id"),
            "lease_id": info.get("lease_id"),
            "runner_id": info.get("runner_id"),
            "input_sha256": info.get("input_sha256"),
            "prompt_path": info.get("prompt_path"),
            "prompt_sha256": info.get("prompt_sha256"),
            "status": "ok",
            "source": "local_takt",
            "artifact_path": info.get("artifact_path"),
            "artifact_sha256": info.get("artifact_sha256"),
            "output": info.get("output"),
            "receipt": info.get("receipt"),
        })
    sealed = {
        "schema": SEALED_SCHEMA,
        "work_id": state["work_id"],
        "input_version": state["input_version"],
        "delegation_sha256": state["delegation_sha256"],
        "public_input_sha256": state["public_input_sha256"],
        "expected_roles": list(ROLE_ORDER),
        "responses": responses,
    }
    write_json(out_dir / "sealed_responses.json", sealed)


def register_role(state: dict[str, Any], out_dir: Path, delegation: dict[str, Any],
                  role: str) -> dict[str, Any]:
    info = state["roles"][role]
    if info.get("status") != "not_started":
        return info
    needed = sum(1 for r in ROLE_ORDER if state["roles"][r].get("status") != "sealed")
    budget = int(state.get("budget_max_attempts", 0))
    if state["attempts_used"] + needed > budget:
        state["gaps"].append("insufficient_attempt_budget")
        state["status"] = "pending_review"
        info["status"] = "budget_blocked"
        save_state(out_dir, state)
        return info
    packet = team_model.packet_for_role(delegation, role, str(info.get("member_id")))
    if packet.get("public_input_sha256") != state.get("public_input_sha256"):
        state["gaps"].append("content_changed_before_dispatch")
        state["status"] = "pending_review"
        save_state(out_dir, state)
        return info
    prompt_bytes = (json.dumps(packet, ensure_ascii=False, sort_keys=True,
                               separators=(",", ":")) + "\n").encode("utf-8")
    prompt_rel = f"sealed/{role}.prompt.json"
    write_bytes(out_dir / prompt_rel, prompt_bytes)
    idempotency_key = (f"r9/{safe_token(state['work_id'])}/"
                       f"{safe_token(state['public_input_sha256'][:16])}/{role}")
    info.update({
        "status": "registered",
        "input_sha256": state["public_input_sha256"],
        "prompt_path": prompt_rel,
        "prompt_sha256": hashlib.sha256(prompt_bytes).hexdigest(),
        "idempotency_key": idempotency_key,
        "registered_at": now_iso(),
    })
    state["attempts_used"] = int(state.get("attempts_used", 0)) + 1
    state["events"].append({"at": now_iso(), "event": "role_registered",
                            "role": role, "attempts_used": state["attempts_used"]})
    save_state(out_dir, state)
    return info


def seal_role_result(state: dict[str, Any], out_dir: Path, role: str,
                     harness: TaktHarness, flow_id: str,
                     flow_result: dict[str, Any]) -> bool:
    info = state["roles"][role]
    raw = flow_result.get("result_raw") or b""
    try:
        answer = json.loads(raw.decode("utf-8"))
        if not isinstance(answer, dict):
            raise ValueError("worker output is not an object")
    except Exception as error:
        info["status"] = "invalid_output"
        info["error"] = f"invalid_worker_output:{type(error).__name__}"
        state["gaps"].append(f"invalid_worker_output:{role}")
        save_state(out_dir, state)
        return False
    sealed_rel = f"sealed/{role}.artifact.json"
    write_bytes(out_dir / sealed_rel, raw)
    prompt_path = out_dir / str(info.get("prompt_path", ""))
    prompt_ok = prompt_path.is_file() and hashlib.sha256(prompt_path.read_bytes()).hexdigest() == info.get("prompt_sha256")
    if not prompt_ok:
        state["gaps"].append(f"prompt_changed:{role}")
    usage = harness.usage(flow_id)
    attempts = usage.get("attempts") if isinstance(usage, dict) else []
    attempts = attempts if isinstance(attempts, list) else []
    if len(attempts) != 1:
        state["gaps"].append(f"attempt_count_abnormal:{role}:{len(attempts)}")
    attempt = attempts[0] if attempts else {}
    job = flow_result.get("job") or {}
    job_id = str(attempt.get("job_id") or job.get("id") or "")
    lease_id = str(attempt.get("lease_id") or job.get("completed_lease_id")
                   or job.get("lease_id") or "")
    runner_id = str(attempt.get("runner_id") or job.get("lease_owner") or "")
    result_uri = str(flow_result.get("result_uri") or "")
    takt_artifact_rel = ""
    if result_uri.startswith("artifact://"):
        key = result_uri[len("artifact://"):]
        takt_path = out_dir / "takt" / "artifacts" / key
        takt_artifact_rel = "takt/artifacts/" + key
        if takt_path.is_file():
            if takt_path.read_bytes() != raw:
                state["gaps"].append(f"artifact_store_mismatch:{role}")
        else:
            state["gaps"].append(f"artifact_store_missing:{role}")
    started = int(job.get("started_at_ms") or 0)
    finished = int(job.get("finished_at_ms") or 0)
    elapsed_ms = max(0, finished - started) if started and finished else int(round(flow_result.get("elapsed_seconds", 0) * 1000))
    info.update({
        "status": "sealed",
        "flow_id": flow_id,
        "attempt_id": f"{job_id}:{lease_id}",
        "job_id": job_id,
        "lease_id": lease_id,
        "runner_id": runner_id,
        "flow_status": flow_result.get("status"),
        "terminal_state": attempt.get("state") or "completed",
        "controller_decision": attempt.get("decision") or "",
        "attempt_count": len(attempts),
        "artifact_path": sealed_rel,
        "artifact_sha256": hashlib.sha256(raw).hexdigest(),
        "takt_artifact_path": takt_artifact_rel,
        "prompt_sha256": info.get("prompt_sha256"),
        "input_sha256": info.get("input_sha256") or state["public_input_sha256"],
        "output": answer,
        "output_canonical_sha256": team_model.sha256_text(team_model.canonical(answer)),
        "source": "local_takt",
        "execution_source": "local_deterministic",
        "started_at_ms": started,
        "finished_at_ms": finished,
        "local_elapsed_ms": elapsed_ms,
        "receipt": {
            "source": "local_deterministic",
            "measure": "not_applicable",
            "total": None,
            "details": {},
            "usage_query_status": (usage.get("summary", {}) if isinstance(usage, dict) else {}).get("usage_status", ""),
            "note": "local deterministic worker; no model token billing; attempt recorded in Takt",
        },
        "sealed_at": now_iso(),
    })
    state["events"].append({"at": now_iso(), "event": "role_sealed",
                            "role": role, "flow_id": flow_id,
                            "artifact_sha256": info["artifact_sha256"]})
    save_state(out_dir, state)
    write_sealed_responses(out_dir, state)
    return True


def dispatch_role_new(harness: TaktHarness, state: dict[str, Any], out_dir: Path,
                      delegation: dict[str, Any], role: str,
                      stop_after_dispatch: bool = False) -> Any:
    info = register_role(state, out_dir, delegation, role)
    if info.get("status") != "registered":
        return False
    prompt_path = out_dir / str(info.get("prompt_path"))
    prompt_bytes = prompt_path.read_bytes()
    flow_id = harness.submit_role_flow(
        role, state["work_id"], state["public_input_sha256"], prompt_bytes,
        str(info["idempotency_key"]))
    info["flow_id"] = flow_id
    info["status"] = "registered_flow"
    state["events"].append({"at": now_iso(), "event": "flow_submitted",
                            "role": role, "flow_id": flow_id})
    save_state(out_dir, state)
    flow_result = harness.wait_flow(flow_id)
    if flow_result["status"] != "succeeded":
        info["status"] = "failed"
        info["error"] = flow_result.get("error") or flow_result["status"]
        state["gaps"].append(f"attempt_failed:{role}:{flow_result['status']}")
        state["events"].append({"at": now_iso(), "event": "flow_failed",
                                "role": role, "flow_id": flow_id})
        save_state(out_dir, state)
        return False
    if stop_after_dispatch:
        info["status"] = "dispatched_unsealed"
        info["flow_completed_status"] = "succeeded"
        save_state(out_dir, state)
        return "interrupted_after_dispatch"
    return seal_role_result(state, out_dir, role, harness, flow_id, flow_result)


def process_role_existing(harness: TaktHarness, state: dict[str, Any],
                          out_dir: Path, delegation: dict[str, Any], role: str,
                          stop_after_first: bool = False) -> Any:
    info = state["roles"][role]
    status = info.get("status")
    if status == "sealed":
        return True
    if status in ("failed", "invalid_output", "budget_blocked"):
        return False
    if status == "not_started":
        result = dispatch_role_new(harness, state, out_dir, delegation, role, False)
        if result is True and stop_after_first and role == "analyst":
            state["status"] = "interrupted_after_first_sealed"
            state["events"].append({"at": now_iso(), "event": "interrupted_after_first_sealed"})
            save_state(out_dir, state)
            return "interrupted_after_first"
        return result
    if status in ("registered", "registered_flow", "dispatched_unsealed"):
        flow_id = info.get("flow_id") or harness.lookup_flow(str(info.get("idempotency_key", "")))
        if not flow_id:
            state["gaps"].append(f"unconfirmed_attempt:{role}")
            state["status"] = "pending_review"
            state["events"].append({"at": now_iso(), "event": "unconfirmed_attempt",
                                    "role": role})
            save_state(out_dir, state)
            return False
        info["flow_id"] = flow_id
        save_state(out_dir, state)
        try:
            flow_result = harness.wait_flow(flow_id, timeout=15)
        except Exception:
            state["gaps"].append(f"unconfirmed_attempt:{role}")
            state["status"] = "pending_review"
            save_state(out_dir, state)
            return False
        if flow_result["status"] != "succeeded":
            info["status"] = "failed"
            info["error"] = flow_result.get("error") or flow_result["status"]
            state["gaps"].append(f"attempt_failed:{role}:{flow_result['status']}")
            save_state(out_dir, state)
            return False
        return seal_role_result(state, out_dir, role, harness, flow_id, flow_result)
    state["gaps"].append(f"unknown_role_status:{role}:{status}")
    save_state(out_dir, state)
    return False


def verify_delegation_copy(out_dir: Path, state: dict[str, Any]) -> list[str]:
    gaps: list[str] = []
    rel = str(state.get("delegation_copy_path") or "")
    path = out_dir / rel if rel else out_dir / "sealed" / "delegation.json"
    if not rel or not path.is_file():
        return ["delegation_copy_missing"]
    if hashlib.sha256(path.read_bytes()).hexdigest() != state.get("delegation_sha256"):
        gaps.append("delegation_copy_changed")
    return gaps


def verify_sealed_integrity(out_dir: Path, state: dict[str, Any], role: str) -> list[str]:
    gaps: list[str] = []
    info = state["roles"].get(role) or {}
    if info.get("status") != "sealed":
        gaps.append(f"missing_sealed_result:{role}")
        return gaps
    artifact_rel = str(info.get("artifact_path") or "")
    artifact_path = out_dir / artifact_rel
    if not artifact_rel or not artifact_path.is_file():
        gaps.append(f"sealed_artifact_missing:{role}")
    else:
        data = artifact_path.read_bytes()
        if hashlib.sha256(data).hexdigest() != info.get("artifact_sha256"):
            gaps.append(f"sealed_artifact_changed:{role}")
        else:
            try:
                parsed = json.loads(data.decode("utf-8"))
                if team_model.canonical(parsed) != team_model.canonical(info.get("output")):
                    gaps.append(f"sealed_output_metadata_mismatch:{role}")
            except Exception:
                gaps.append(f"sealed_artifact_invalid_json:{role}")
    prompt_rel = str(info.get("prompt_path") or "")
    prompt_path = out_dir / prompt_rel
    if not prompt_rel or not prompt_path.is_file():
        gaps.append(f"sealed_prompt_missing:{role}")
    elif hashlib.sha256(prompt_path.read_bytes()).hexdigest() != info.get("prompt_sha256"):
        gaps.append(f"sealed_prompt_changed:{role}")
    takt_rel = str(info.get("takt_artifact_path") or "")
    if not takt_rel:
        gaps.append(f"takt_artifact_path_missing:{role}")
    else:
        takt_path = out_dir / takt_rel
        if not takt_path.is_file():
            gaps.append(f"takt_artifact_missing:{role}")
        elif hashlib.sha256(takt_path.read_bytes()).hexdigest() != info.get("artifact_sha256"):
            gaps.append(f"takt_artifact_changed:{role}")
    return gaps


def finalize_workspace(out_dir: Path, state: dict[str, Any]) -> dict[str, Any]:
    copy_gaps = verify_delegation_copy(out_dir, state)
    try:
        delegation = json.loads((out_dir / state["delegation_copy_path"]).read_text(encoding="utf-8"))
    except Exception:
        delegation = {"work_id": state.get("work_id"), "prior": state.get("prior"),
                      "appointments": state.get("appointments"), "documents": [],
                      "threshold_pct": None, "unit": None, "as_of": None}
    gaps = list(dict.fromkeys(str(g) for g in state.get("gaps", []) + copy_gaps))
    for role in ROLE_ORDER:
        gaps.extend(verify_sealed_integrity(out_dir, state, role))

    appointments = appointments_of(delegation)
    revoked = sorted(set(appointments.values()) & set(revoked_members(delegation)))
    if revoked:
        gaps.append("role_revoked:" + ",".join(revoked))
    if len(set(appointments.values())) != len(appointments):
        gaps.append("role_conflict")

    roles_ok = all(state["roles"][role].get("status") == "sealed" for role in ROLE_ORDER)
    sealed_attempts = [state["roles"][r].get("attempt_id") for r in ROLE_ORDER]
    if len(set(sealed_attempts)) != len(sealed_attempts):
        gaps.append("roles_not_independent_duplicate_attempt")
    for role in ROLE_ORDER:
        info = state["roles"].get(role) or {}
        if info.get("attempt_count") not in (1, None):
            gaps.append(f"attempt_count_abnormal:{role}:{info.get('attempt_count')}")
    if int(state.get("attempts_used", 0)) > int(state.get("budget_max_attempts", 0)):
        gaps.append("attempt_budget_exceeded")

    reference_bundle = team_model.reference_evidence(delegation)
    reference_gaps = list(reference_bundle.get("gaps", []))
    gaps.extend(reference_gaps)
    reference = reference_bundle.get("reference") if reference_bundle.get("agree") else None

    valid_roles: dict[str, bool] = {}
    role_outputs: dict[str, dict[str, Any]] = {}
    for role in ROLE_ORDER:
        info = state["roles"].get(role) or {}
        if info.get("status") != "sealed":
            valid_roles[role] = False
            continue
        output = info.get("output") if isinstance(info.get("output"), dict) else {}
        role_outputs[role] = output
        if not isinstance(reference, dict) or reference.get("judgment") == "insufficient":
            valid_roles[role] = False
            continue
        packet = team_model.packet_for_role(delegation, role, str(info.get("member_id")))
        if packet.get("public_input_sha256") != state.get("public_input_sha256"):
            gaps.append(f"content_changed:{role}")
        reasons = team_model.validate_answer_against_reference(output, packet, reference)
        if output.get("worker_job_id") and info.get("job_id") and output.get("worker_job_id") != info.get("job_id"):
            reasons.append("worker_job_binding_mismatch")
        if output.get("worker_lease_id") and info.get("lease_id") and output.get("worker_lease_id") != info.get("lease_id"):
            reasons.append("worker_lease_binding_mismatch")
        for reason in reasons:
            gaps.append(f"verification_failed:{role}:{reason}")
        valid_roles[role] = not reasons

    gaps = list(dict.fromkeys(gaps))
    prior = copy.deepcopy(delegation.get("prior") or {})
    decision: dict[str, Any] = {
        "status": "pending_review",
        "adopted_judgment": None,
        "adopted_ratio_pct": None,
        "adopted_citations": [],
        "prior": prior,
        "prior_status": "pending_review",
        "reason": "",
        "gaps": gaps,
        "tracking_marker": {
            "name": "r9_internal_tracking_marker",
            "previous": prior.get("judgment"),
            "current": "pending_review",
            "updated": False,
        },
        "owner_intervention_required": False,
        "next_review_condition": "核对缺口或重新组织独立核查；不得挑选有利答案或跳过独立复核。",
    }

    if not roles_ok:
        missing = [r for r in ROLE_ORDER if state["roles"][r].get("status") != "sealed"]
        decision["status"] = "pending_review"
        decision["reason"] = "独立核查未取得两份封存结果，不能采用；缺口角色：" + ",".join(missing) + "。"
        decision["gaps"] = gaps
    elif revoked or len(set(appointments.values())) != len(appointments):
        decision["status"] = "blocked"
        decision["reason"] = "采用时岗位授权失效或岗位冲突，保留待办且不得自动采用。"
        decision["owner_intervention_required"] = True
        decision["gaps"] = gaps
    elif reference is None or reference.get("judgment") == "insufficient":
        decision["status"] = "pending_review"
        source_gaps = []
        if reference is not None:
            source_gaps = [f"source_missing_evidence:{x}" for x in reference.get("missing_evidence", [])]
        decision["gaps"] = list(dict.fromkeys(gaps + source_gaps))
        decision["reason"] = "公开材料没有可供核对的完整数字，团队保留未决并列出具体缺证项。"
        decision["next_review_condition"] = "补齐并取得关键金额或口径材料后重新登记独立核查。"
    elif not all(valid_roles.get(role) for role in ROLE_ORDER):
        decision["status"] = "pending_review"
        decision["reason"] = "至少一份封存结果未通过来源金额、两位小数、引用或阈值核对；即使两人给出相同错数也不得采用。"
        decision["gaps"] = gaps
        decision["next_review_condition"] = "定位返回与原始材料不一致之处，重新组织独立核查；不得把相同错数当一致意见。"
    elif gaps:
        decision["status"] = "pending_review"
        decision["reason"] = "存在封存完整性、输入版本、来源、授权或预算缺口，不能自动采用。"
        decision["gaps"] = gaps
        decision["next_review_condition"] = "先核对缺口与原始执行记录，再决定是否重新登记核查。"
    else:
        keys = ("judgment", "ratio_pct", "base_amount", "current_amount",
                "base_citation", "current_citation", "citations")
        analyst = role_outputs["analyst"]
        reviewer = role_outputs["reviewer"]
        disagreement = [key for key in keys if analyst.get(key) != reviewer.get(key)]
        if disagreement:
            decision["status"] = "undecided"
            decision["reason"] = "研究员与独立复核员在关键结果上存在分歧，团队保留未决，不挑选有利答案或要求所有者判断数字。"
            decision["gaps"] = list(dict.fromkeys(gaps + ["analyst_reviewer_disagreement:" + ",".join(disagreement)]))
            decision["next_review_condition"] = "针对分歧字段重新取数/复算并复查条件；意见仍不一致则维持未决。"
        else:
            adopted = reference
            decision.update({
                "status": "adopted",
                "adopted_judgment": adopted["judgment"],
                "adopted_ratio_pct": adopted["ratio_pct"],
                "adopted_citations": adopted["citations"],
                "prior_status": "superseded" if prior.get("judgment") != adopted["judgment"] else "confirmed",
                "reason": (
                    f"两份独立核查封存结果与负责人对公开原件的复算一致：基数{adopted['base_amount']}万元"
                    f"（{adopted['base_citation']}），本期{adopted['current_amount']}万元"
                    f"（{adopted['current_citation']}），未舍入同比按阈值比较得{adopted['judgment']}，"
                    f"显示两位小数{adopted['ratio_pct']}%。原判断保留在历史记录中。"
                ),
                "gaps": gaps,
                "tracking_marker": {
                    "name": "r9_internal_tracking_marker",
                    "previous": prior.get("judgment"),
                    "current": adopted["judgment"],
                    "updated": True,
                },
                "owner_intervention_required": bool(gaps),
                "next_review_condition": "如年报或新的更正公告到达，重新登记核查；未取得证据不得自动采用。",
            })
    state["decision"] = decision
    state["status"] = decision["status"]
    state["gaps"] = decision["gaps"]
    state["events"].append({"at": now_iso(), "event": "decision",
                            "status": decision["status"], "gaps": decision["gaps"]})
    save_state(out_dir, state)
    report = build_report(out_dir, state)
    write_json(out_dir / "report.json", report)
    write_text(out_dir / "brief.md", render_brief(report))
    return report


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f".tmp.{os.getpid()}")
    with temporary.open("w", encoding="utf-8") as handle:
        handle.write(text)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def build_report(out_dir: Path, state: dict[str, Any]) -> dict[str, Any]:
    decision = copy.deepcopy(state.get("decision") or {})
    roles_report: dict[str, Any] = {}
    uncertainties: list[str] = []
    local_ms_total = 0
    for role in ROLE_ORDER:
        info = copy.deepcopy(state["roles"].get(role, {}))
        output = info.get("output") if isinstance(info.get("output"), dict) else {}
        for note in output.get("uncertainties", []) if output else []:
            if note not in uncertainties:
                uncertainties.append(str(note))
        local_ms_total += int(info.get("local_elapsed_ms") or 0)
        roles_report[role] = {
            "role": role,
            "member_id": info.get("member_id"),
            "status": info.get("status"),
            "execution_source": info.get("execution_source", "local_deterministic"),
            "flow_id": info.get("flow_id"),
            "attempt_id": info.get("attempt_id"),
            "job_id": info.get("job_id"),
            "lease_id": info.get("lease_id"),
            "runner_id": info.get("runner_id"),
            "attempt_count": info.get("attempt_count"),
            "flow_status": info.get("flow_status"),
            "terminal_state": info.get("terminal_state"),
            "controller_decision": info.get("controller_decision"),
            "artifact_path": info.get("artifact_path"),
            "artifact_sha256": info.get("artifact_sha256"),
            "takt_artifact_path": info.get("takt_artifact_path"),
            "prompt_path": info.get("prompt_path"),
            "prompt_sha256": info.get("prompt_sha256"),
            "input_sha256": info.get("input_sha256"),
            "local_elapsed_ms": info.get("local_elapsed_ms"),
            "receipt": info.get("receipt"),
            "output": output,
            "error": info.get("error", ""),
        }
    gaps = list(decision.get("gaps") or state.get("gaps") or [])
    cost = {
        "local_execution_attempts": int(state.get("attempts_used", 0)),
        "attempt_budget": int(state.get("budget_max_attempts", 0)),
        "local_elapsed_ms_total": local_ms_total,
        "model_calls": 0,
        "model_tokens": None,
        "model_token_note": "local deterministic workers have no model token billing; no Takt outer model usage record",
        "tool_interaction_receipts_used": 0,
        "development_session_usage_excluded": True,
    }
    report = {
        "schema": REPORT_SCHEMA,
        "work_id": state.get("work_id"),
        "input_version": state.get("input_version"),
        "generated_at": now_iso(),
        "delegation_sha256": state.get("delegation_sha256"),
        "delegation_copy_path": state.get("delegation_copy_path"),
        "public_input_sha256": state.get("public_input_sha256"),
        "appointments": state.get("appointments"),
        "prior": state.get("prior"),
        "status": decision.get("status") or state.get("status"),
        "decision": decision,
        "gaps": gaps,
        "uncertainties": uncertainties,
        "roles": roles_report,
        "cost": cost,
        "execution_mode": "local_deterministic_offline_takt_capsule",
        "real_model_calls": 0,
        "model_receipts": [],
        "offline_vs_experiment": {
            "local_takt_attempts": int(state.get("attempts_used", 0)),
            "model_attempts": 0,
            "note": "R9 local deterministic execution only; real interactive model entry remains closed.",
        },
        "reproduce_commands": [
            f"python3 {Path(__file__).resolve()} reopen --out {Path(out_dir).resolve()}",
            ("python3 " + str((HERE / 'ingest.py').resolve()) +
             f" verify --delegation {Path(out_dir).resolve() / state.get('delegation_copy_path', 'sealed/delegation.json')}"
             f" --sealed {Path(out_dir).resolve() / 'sealed_responses.json'}"
             " --out <new-ingest-dir>"),
        ],
        "recovery_limits": [
            "single-writer local workflow; concurrent writers or cross-machine recovery unsupported",
            "crash before state registration persistence is not covered; pending Takt attempt is queried but never relaunched",
            "sealed artifact/prompt/Takt artifact hash mismatches stop adoption as pending_review",
        ],
        "limits": [
            "analyst and reviewer share the team_model module, team_worker script and Takt/Capsule runtime; their extraction/calculation paths are distinct (regex vs clause scanner) and lead re-checks with both methods, but shared-code/common-mode risk remains",
            "local deterministic workers have no model token billing and do not measure real model quality or organizational benefit",
            "real interactive model entry remains closed; simulated/fixture/tool receipts are separated in ingestion",
            "research check brief only, no investment advice",
        ],
        "answer_policy": "研究核查简报，不构成投资建议；研判只来自公开材料计算结果和封存独立回包。",
    }
    return report


def render_brief(report: dict[str, Any]) -> str:
    decision = report["decision"]
    prior = report.get("prior") or {}
    gaps = report.get("gaps") or []
    adopted = decision.get("status") == "adopted"
    lines = [
        "# R9 单事件研究负责人简报",
        "",
        f"- 工作：`{report.get('work_id')}`；输入版本：`{report.get('input_version')}`；"
        f"委托摘要：`{report.get('delegation_sha256')}`",
        f"- 执行来源：本地确定性替身经 Takt 控制器/runner/Capsule（真实模型调用 0 次）。",
        "",
        "## 发生了什么",
        "",
        (
            f"两份独立核查（研究员与独立复核员）已分别经 Takt 尝试完成并封存，"
            f"负责人按确定性规则核对后状态为 `{decision.get('status')}`。"
            if all((report.get("roles", {}).get(r, {}).get("status") == "sealed") for r in ROLE_ORDER)
            else f"本轮流程状态为 `{decision.get('status')}`；未形成两份可采用的独立封存结果。"
        ),
        "",
        "## 原结论还能不能用",
        "",
        f"原判断：`{prior.get('judgment')}`（修订 {prior.get('revision')}，来源 `{prior.get('source')}`），"
        f"状态：`{decision.get('prior_status')}`。",
    ]
    if adopted:
        lines.append(
            f"当前可采用结论：`{decision.get('adopted_judgment')}`，"
            f"增幅 `{decision.get('adopted_ratio_pct')}%`，引用 `{', '.join(decision.get('adopted_citations') or [])}`；"
            f"跟踪标记由 `{decision.get('tracking_marker', {}).get('previous')}` 更新为 "
            f"`{decision.get('tracking_marker', {}).get('current')}`。")
    else:
        lines.append("本轮没有自动采用新结论；原判断与依据保留，未决/缺口如下。")
    lines += [
        "",
        "## 根据什么",
        "",
        decision.get("reason") or "见结构化记录。",
    ]
    if gaps:
        lines.append("缺证/保留项：" + "；".join(gaps) + "。")
    if report.get("uncertainties"):
        lines.append("已知不确定项：" + "；".join(report["uncertainties"]) + "。")
    lines += [
        "",
        "## 耗费多少",
        "",
        f"本地 Takt 执行尝试 {report['cost']['local_execution_attempts']}/{report['cost']['attempt_budget']}；"
        f"本地执行耗时合计 {report['cost']['local_elapsed_ms_total']} ms；模型调用 0，模型 token 不适用（未构造 token 账单）；"
        "研发/审查会话消耗不计入本实验。",
        "",
        "## 还有什么未知",
        "",
        "；".join(report.get("uncertainties") or ["无额外未知项"]) + "。",
        "",
        "## 团队下一步与所有者介入",
        "",
        (decision.get("next_review_condition") or "按缺口复查。"),
        f"是否需要所有者介入：{'是' if decision.get('owner_intervention_required') else '否'}。",
        "",
        "> 本简报仅用于单事件公告核查流程与证据检查，不构成投资建议。",
        "",
    ]
    return "\n".join(lines)


def terminal_summary(report: dict[str, Any]) -> dict[str, Any]:
    decision = report.get("decision") or {}
    return {
        "ok": True,
        "status": report.get("status"),
        "decision_status": decision.get("status"),
        "adopted_judgment": decision.get("adopted_judgment"),
        "adopted_ratio_pct": decision.get("adopted_ratio_pct"),
        "attempts_used": (report.get("cost") or {}).get("local_execution_attempts"),
        "gaps": report.get("gaps", []),
        "owner_intervention_required": decision.get("owner_intervention_required"),
    }


def run_event(controller: Path, runner: Path, delegation_path: Path,
              out_dir: Path, worker: Path, stop_after_first: bool = False,
              stop_after_dispatch: bool = False) -> dict[str, Any]:
    state = initialize_state(out_dir, delegation_path, worker)
    state["controller_bin"] = str(controller)
    state["runner_bin"] = str(runner)
    save_state(out_dir, state)
    if state["status"] in ("blocked", "prior_retained"):
        report = build_report(out_dir, state)
        write_json(out_dir / "report.json", report)
        write_text(out_dir / "brief.md", render_brief(report))
        return report
    delegation = json.loads((out_dir / state["delegation_copy_path"]).read_text(encoding="utf-8"))
    harness = TaktHarness(controller, runner, worker, out_dir / "takt")
    harness.start()
    try:
        if stop_after_dispatch:
            outcome = dispatch_role_new(harness, state, out_dir, delegation, "analyst",
                                        stop_after_dispatch=True)
            if outcome == "interrupted_after_dispatch":
                state["status"] = "interrupted_after_dispatch"
                save_state(out_dir, state)
                return {"ok": True, "status": "interrupted_after_dispatch",
                        "decision_status": "interrupted", "attempts_used": state["attempts_used"],
                        "gaps": []}
        else:
            outcome = process_role_existing(harness, state, out_dir, delegation, "analyst",
                                            stop_after_first=stop_after_first)
            if outcome == "interrupted_after_first":
                return {"ok": True, "status": "interrupted_after_first_sealed",
                        "decision_status": "interrupted", "attempts_used": state["attempts_used"],
                        "gaps": []}
        if state["roles"]["analyst"].get("status") != "sealed":
            report = finalize_workspace(out_dir, state)
            return terminal_summary(report)
        if not stop_after_first:
            process_role_existing(harness, state, out_dir, delegation, "reviewer")
        report = finalize_workspace(out_dir, state)
        return terminal_summary(report)
    finally:
        harness.stop()


def reopen_event(out_dir: Path) -> dict[str, Any]:
    state = load_state(out_dir)
    integrity_gaps: list[str] = []
    integrity_gaps.extend(verify_delegation_copy(out_dir, state))
    for role in ROLE_ORDER:
        integrity_gaps.extend(verify_sealed_integrity(out_dir, state, role))
    integrity_gaps = sorted(set(integrity_gaps))
    report_path = out_dir / "report.json"
    report_status = None
    if report_path.is_file():
        try:
            report_status = json.loads(report_path.read_text(encoding="utf-8")).get("status")
        except Exception:
            report_status = "unreadable"
    decision = state.get("decision") or {}
    historical = None
    if decision:
        historical = {
            "status": decision.get("status"),
            "adopted_judgment": decision.get("adopted_judgment"),
            "adopted_ratio_pct": decision.get("adopted_ratio_pct"),
            "adopted_citations": decision.get("adopted_citations"),
            "prior": decision.get("prior"),
            "prior_status": decision.get("prior_status"),
            "decision_sha256": team_model.sha256_text(team_model.canonical(decision)),
            "report_sha256": hashlib.sha256(report_path.read_bytes()).hexdigest() if report_path.is_file() else None,
        }
    if integrity_gaps:
        return {
            "ok": False,
            "action": "reopen",
            "work_id": state.get("work_id"),
            "status": "invalidated_evidence",
            "decision_status": "invalidated",
            "adopted_judgment": None,
            "adopted_ratio_pct": None,
            "current_adoption_valid": False,
            "historical_adoption": historical,
            "attempts_used": state.get("attempts_used"),
            "sealed_roles": [r for r in ROLE_ORDER if state["roles"][r].get("status") == "sealed"],
            "integrity_gaps": integrity_gaps,
            "gaps": integrity_gaps,
            "report_cached": report_path.is_file(),
            "report_status": report_status,
            "note": "Historical adoption record preserved; current view cannot use the damaged evidence and no work is relaunched.",
        }
    return {
        "ok": True,
        "action": "reopen",
        "work_id": state.get("work_id"),
        "status": state.get("status"),
        "decision_status": decision.get("status"),
        "adopted_judgment": decision.get("adopted_judgment"),
        "adopted_ratio_pct": decision.get("adopted_ratio_pct"),
        "current_adoption_valid": decision.get("status") == "adopted",
        "attempts_used": state.get("attempts_used"),
        "sealed_roles": [r for r in ROLE_ORDER if state["roles"][r].get("status") == "sealed"],
        "integrity_gaps": [],
        "gaps": [],
        "historical_adoption": historical,
        "report_cached": report_path.is_file(),
        "report_status": report_status,
    }

def resume_event(controller: Path, runner: Path, out_dir: Path,
                 delegation_path: Path | None = None,
                 worker: Path | None = None) -> dict[str, Any]:
    state = load_state(out_dir)
    terminal = {"adopted", "undecided", "pending_review", "blocked", "prior_retained"}
    if state.get("status") in terminal and (out_dir / "report.json").is_file():
        return reopen_event(out_dir)
    copy_gaps = verify_delegation_copy(out_dir, state)
    if copy_gaps:
        refusal = {
            "ok": False,
            "status": "rejected_external_copy_damaged",
            "decision_status": "refused",
            "current_adoption_valid": False,
            "attempts_used": state.get("attempts_used"),
            "gaps": copy_gaps,
            "integrity_gaps": copy_gaps,
            "work_state_unchanged": True,
            "note": "internal sealed delegation copy hash mismatch/missing; refusing resume without dispatch or adoption",
        }
        write_json(out_dir / "recovery_refusal.json", refusal)
        return refusal
    if delegation_path is not None and delegation_path.is_file():
        if hashlib.sha256(delegation_path.read_bytes()).hexdigest() != state.get("delegation_sha256"):
            refusal = {
                "ok": False,
                "status": "rejected_external_copy_damaged",
                "decision_status": "refused",
                "current_adoption_valid": False,
                "attempts_used": state.get("attempts_used"),
                "gaps": ["content_changed"],
                "integrity_gaps": ["content_changed"],
                "work_state_unchanged": True,
                "note": "provided delegation differs from sealed input version; refusing resume",
            }
            write_json(out_dir / "recovery_refusal.json", refusal)
            return refusal
    sealed_gaps: list[str] = []
    for role in ROLE_ORDER:
        if state["roles"][role].get("status") == "sealed":
            sealed_gaps.extend(verify_sealed_integrity(out_dir, state, role))
    if sealed_gaps:
        state["gaps"].extend(sealed_gaps)
        state["status"] = "pending_review"
        save_state(out_dir, state)
        report = finalize_workspace(out_dir, state)
        return terminal_summary(report)
    worker = Path(worker) if worker else Path(state.get("worker_path") or DEFAULT_WORKER)
    delegation = json.loads((out_dir / state["delegation_copy_path"]).read_text(encoding="utf-8"))
    harness = TaktHarness(controller, runner, worker, out_dir / "takt")
    harness.start()
    try:
        for role in ROLE_ORDER:
            if state["roles"][role].get("status") == "sealed":
                continue
            outcome = process_role_existing(harness, state, out_dir, delegation, role)
            if outcome is not True:
                break
        report = finalize_workspace(out_dir, state)
        return terminal_summary(report)
    finally:
        harness.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description="R9 single-event research team practice")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("run")
    p.add_argument("--controller", required=True)
    p.add_argument("--runner", required=True)
    p.add_argument("--delegation", default=str(DEFAULT_DELEGATION))
    p.add_argument("--out", required=True)
    p.add_argument("--worker", default=str(DEFAULT_WORKER))
    p.add_argument("--stop-after-first", action="store_true")
    p.add_argument("--stop-after-dispatch", action="store_true")
    p = sub.add_parser("resume")
    p.add_argument("--controller", required=True)
    p.add_argument("--runner", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--delegation", default=None)
    p.add_argument("--worker", default=None)
    p = sub.add_parser("reopen")
    p.add_argument("--out", required=True)
    args = parser.parse_args()
    try:
        if args.command == "run":
            result = run_event(Path(args.controller), Path(args.runner),
                               Path(args.delegation), Path(args.out),
                               Path(args.worker), args.stop_after_first,
                               args.stop_after_dispatch)
        elif args.command == "resume":
            result = resume_event(Path(args.controller), Path(args.runner),
                                  Path(args.out),
                                  Path(args.delegation) if args.delegation else None,
                                  Path(args.worker) if args.worker else None)
        else:
            result = reopen_event(Path(args.out))
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return 0 if result.get("ok", True) else 1
    except Exception as error:
        print(json.dumps({"ok": False, "error": f"{type(error).__name__}: {error}"},
                         ensure_ascii=False))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
