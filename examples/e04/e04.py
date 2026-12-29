#!/usr/bin/env python3
"""R8 offline execution, metering, collaboration pilot and admission checks.

The example only invokes a local simulated CLI during normal runs.  It uses
the real Takt controller and runner, Capsule's ProcessAgentRuntime, Capsule's
Claude adapter, the public HTTP API and public usage query.  Real Claude
Code calls are never started by this program; see the R8 record for the
admission evidence and the separate brain approval requirement.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import importlib.util
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from pathlib import Path
from typing import Any

sys.dont_write_bytecode = True

HERE = Path(__file__).resolve().parent
TAKT_ROOT = HERE.parents[1]
REPO_ROOT = TAKT_ROOT.parent


def capsule_root() -> Path:
    configured = os.environ.get("TAKT_CAPSULE_DIR")
    if configured:
        return Path(configured)
    return REPO_ROOT / "capsule"


CAPSULE_ROOT = capsule_root()
DEFAULT_WORKER = CAPSULE_ROOT / "adapters" / "claude_code" / "claude_experiment_worker.py"
DEFAULT_LEGACY_WORKER = CAPSULE_ROOT / "adapters" / "claude_code" / "claude_worker.py"
DEFAULT_SIM = HERE / "sim_claude_cli.py"
DEFAULT_MODEL = "claude-sonnet-5-5"
DEFAULT_POLICY = {
    "sandbox": "read-only",
    "network": "none",
    "tools": [],
    "max_turns": 1,
    "wall_seconds": 10,
    "max_children": 0,
    "max_depth": 0,
}


def canonical(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8")


def write_text(path: Path, text: str, executable: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    if executable:
        path.chmod(0o700)


def load_e03() -> Any:
    path = TAKT_ROOT / "examples" / "e03" / "e03.py"
    spec = importlib.util.spec_from_file_location("e03_r7", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load R7 scorer: {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def git_head(repo: Path) -> str:
    try:
        return subprocess.check_output(
            ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True,
            stderr=subprocess.DEVNULL).strip()
    except Exception:
        return "unknown"


class CheckList:
    def __init__(self) -> None:
        self.items: list[dict[str, Any]] = []

    def add(self, name: str, condition: bool, detail: Any = None) -> bool:
        item = {"name": name, "passed": bool(condition)}
        if detail is not None:
            item["detail"] = detail
        self.items.append(item)
        return bool(condition)

    @property
    def ok(self) -> bool:
        return all(item["passed"] for item in self.items)

    def failed(self) -> list[str]:
        return [item["name"] for item in self.items if not item["passed"]]


def free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class Harness:
    """Starts real Takt controller/runner binaries against a local loopback."""

    def __init__(self, controller_bin: Path, runner_bin: Path, worker: Path,
                 out_dir: Path, model: str = DEFAULT_MODEL,
                 sim_cli: Path | None = DEFAULT_SIM,
                 runner_id: str = "r8-e04") -> None:
        self.controller_bin = Path(controller_bin)
        self.runner_bin = Path(runner_bin)
        self.worker = Path(worker)
        self.sim_cli = Path(sim_cli) if sim_cli else None
        self.out = Path(out_dir)
        if self.out.exists():
            raise ValueError(f"refusing existing output directory: {self.out}")
        self.out.mkdir(parents=True)
        (self.out / "artifacts").mkdir()
        (self.out / "prompts").mkdir()
        (self.out / "plans").mkdir()
        self.model = model
        self.runner_id = runner_id
        self.runner_env_extra: dict[str, str] = {}
        self.controller_proc: subprocess.Popen[str] | None = None
        self.runner_proc: subprocess.Popen[str] | None = None
        self.port = 0
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self.counter = 0
        self.run_token = f"{self.out.name}-{os.getpid()}"
        self.runner_worker = self.worker
        self.runner_sim = self.sim_cli
        self.runner_id_active = self.runner_id

    def start_controller(self, port: int | None = None) -> None:
        self.port = port or free_port()
        cmd = [
            str(self.controller_bin),
            "--host", "127.0.0.1", "--port", str(self.port),
            "--store", "sqlite", "--db", str(self.out / "state.sqlite"),
            "--artifact-dir", str(self.out / "artifacts"),
            "--max-concurrency", "4", "--max-attempts", "1",
            "--lease-seconds", "4", "--tick-ms", "20",
            "--retry-backoff-ms", "20",
        ]
        self.controller_proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        deadline = time.time() + 8.0
        while time.time() < deadline:
            if self.controller_proc.poll() is not None:
                err = self.controller_proc.stderr.read() if self.controller_proc.stderr else ""
                raise RuntimeError(f"controller exited early: {err[:400]}")
            try:
                status, _ = self.request("GET", "/v1/health")
                if status == 200:
                    return
            except Exception:
                pass
            time.sleep(0.05)
        raise RuntimeError("controller did not become healthy")

    def start_runner(self, worker: Path | None = None, sim_cli: Path | None = None,
                     runner_id: str | None = None,
                     env_extra: dict[str, str] | None = None,
                     trusted_metering: bool = True) -> None:
        worker = Path(worker) if worker else self.runner_worker
        sim_cli = Path(sim_cli) if sim_cli else self.runner_sim
        runner_id = runner_id or self.runner_id
        env = os.environ.copy()
        for key in list(env):
            if key.startswith("CAPSULE_"):
                env.pop(key, None)
        if sim_cli:
            env["CAPSULE_CLAUDE_BIN"] = str(sim_cli)
        if env_extra:
            env.update(env_extra)
        cmd = [
            str(self.runner_bin),
            "--controller-host", "127.0.0.1", "--controller-port", str(self.port),
            "--id", runner_id, "--slots", "2", "--lease-seconds", "3",
            "--poll-ms", "30", "--runtime", "capsule",
            "--capability", "sandbox:read-only", "--capability", "network:none",
            "--capsule-worker", str(worker), "--capsule-timeout", "30",
            "--artifact-store", "controller",
            "--prompt-dir", str(self.out / "prompts"),
        ]
        if trusted_metering:
            cmd.insert(cmd.index("--capsule-worker"), "--capsule-trusted-metering")
        self.runner_proc = subprocess.Popen(
            cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.runner_id_active = runner_id
        self.runner_worker = worker
        self.runner_sim = sim_cli
        self.runner_trusted_metering = trusted_metering
        deadline = time.time() + 8.0
        while time.time() < deadline:
            if self.runner_proc.poll() is not None:
                err = self.runner_proc.stderr.read() if self.runner_proc.stderr else ""
                raise RuntimeError(f"runner exited early: {err[:400]}")
            status, body = self.request("GET", "/v1/runners")
            if status == 200:
                try:
                    if any(item.get("id") == runner_id for item in json.loads(body).get("runners", [])):
                        return
                except json.JSONDecodeError:
                    pass
            time.sleep(0.05)
        raise RuntimeError("runner did not register")

    def _stop_process(self, proc: subprocess.Popen[str] | None) -> None:
        if proc is None:
            return
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

    def stop_runner(self) -> None:
        self._stop_process(self.runner_proc)
        self.runner_proc = None

    def stop_controller(self) -> None:
        self._stop_process(self.controller_proc)
        self.controller_proc = None

    def stop(self) -> None:
        self.stop_runner()
        self.stop_controller()

    def restart_persistent(self) -> dict[str, Any]:
        old_port = self.port
        worker, simcl, runner_id = self.runner_worker, self.runner_sim, self.runner_id
        trusted = getattr(self, "runner_trusted_metering", True)
        self.stop_runner()
        self.stop_controller()
        self.start_controller()
        self.start_runner(worker=worker, sim_cli=simcl, runner_id=runner_id,
                         trusted_metering=trusted)
        return {"old_port": old_port, "new_port": self.port,
                "runner_id": runner_id, "db": str(self.out / "state.sqlite"),
                "artifact_dir": str(self.out / "artifacts")}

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
            with self.opener.open(request, timeout=15) as response:
                return response.status, response.read().decode("utf-8")
        except urllib.error.HTTPError as error:
            return error.code, error.read().decode("utf-8", errors="replace")

    def submit(self, name: str, prompt: str, plan: dict[str, Any],
               policy: dict[str, Any] | None = None,
               idempotency_key: str | None = None) -> dict[str, Any]:
        self.counter += 1
        safe = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in name)
        plan_path = self.out / "plans" / f"{self.counter:02d}_{safe}.json"
        write_json(plan_path, plan)
        prompt_full = prompt.rstrip("\n") + f"\nE04_SIM_PLAN={plan_path}\n"
        prompt_path = self.out / "prompts" / f"{self.counter:02d}_{safe}.txt"
        write_text(prompt_path, prompt_full)
        artifact_key = f"e04/{self.run_token}/{self.counter:02d}_{safe}.txt"
        status, upload_body = self.request(
            "PUT", "/v1/artifacts/" + artifact_key, prompt_full, "text/plain")
        if status != 200:
            raise RuntimeError(f"prompt upload failed: {status} {upload_body[:200]}")
        effective_policy = dict(DEFAULT_POLICY)
        if policy:
            effective_policy.update(policy)
        key = idempotency_key or f"e04/{self.run_token}/{self.counter:02d}_{safe}"
        body = {
            "idempotency_key": key,
            "flow": {
                "name": name,
                "nodes": [{
                    "id": "node",
                    "agent_id": "agent",
                    "input_uri": "artifact://" + artifact_key,
                }],
            },
            "agents": [{
                "id": "agent",
                "runtime": "capsule",
                "model": self.model,
                "prompt_ref": "artifact://" + artifact_key,
                "policy": effective_policy,
            }],
        }
        status, response = self.request("POST", "/v1/flows", body)
        if status not in (200, 201):
            raise RuntimeError(f"flow submit failed: {status} {response[:300]}")
        flow_id = json.loads(response).get("id", "")
        if not flow_id:
            raise RuntimeError("flow submit response did not contain id")
        return {
            "name": name, "flow_id": flow_id, "body": body,
            "idempotency_key": key, "prompt_path": str(prompt_path),
            "prompt_sha256": sha256_file(prompt_path),
            "plan_path": str(plan_path), "artifact_key": artifact_key,
            "policy": effective_policy,
        }

    def flow_detail(self, flow_id: str) -> dict[str, Any]:
        status, body = self.request("GET", "/v1/flows/" + flow_id)
        if status != 200:
            raise RuntimeError(f"flow detail failed: {status} {body[:200]}")
        return json.loads(body)

    def wait_flow(self, flow_id: str, timeout: float = 30.0) -> dict[str, Any]:
        started = time.time()
        detail: dict[str, Any] = {}
        status = "unknown"
        while time.time() - started < timeout:
            detail = self.flow_detail(flow_id)
            status = str(detail.get("flow", {}).get("status", "unknown"))
            if status in ("succeeded", "failed", "canceled"):
                break
            time.sleep(0.03)
        else:
            raise RuntimeError(f"flow timed out: {flow_id} status={status}")
        job = (detail.get("jobs") or [{}])[0]
        result_raw = ""
        result_json: Any = None
        output_text = ""
        output_json: Any = None
        result_uri = str(job.get("result_uri") or "")
        if result_uri.startswith("artifact://"):
            key = result_uri[len("artifact://"):]
            code, body = self.request(
                "GET", "/v1/artifacts/" + urllib.parse.quote(key, safe="/"))
            if code == 200:
                result_raw = body
                try:
                    result_json = json.loads(body)
                    if isinstance(result_json, dict) and isinstance(result_json.get("output"), str):
                        output_text = result_json["output"]
                        try:
                            output_json = json.loads(output_text)
                        except json.JSONDecodeError:
                            output_json = None
                except json.JSONDecodeError:
                    pass
        return {
            "flow_id": flow_id, "status": status, "elapsed_seconds": round(time.time() - started, 4),
            "flow": detail.get("flow"), "job": job, "error": str(job.get("error") or ""),
            "result_uri": result_uri, "result_raw": result_raw,
            "result_json": result_json, "output_text": output_text,
            "output_json": output_json,
        }

    def get_usage(self, flow_id: str) -> dict[str, Any]:
        status, body = self.request("GET", "/v1/flows/" + flow_id + "/usage")
        if status != 200:
            raise RuntimeError(f"usage query failed: {status} {body[:200]}")
        return json.loads(body)

    def wait_usage(self, flow_id: str, expect_reported: bool = True,
                   timeout: float = 5.0, settle: float = 0.35) -> dict[str, Any]:
        started = time.time()
        last: dict[str, Any] = {}
        while time.time() - started < timeout:
            last = self.get_usage(flow_id)
            summary = last.get("summary", {})
            if expect_reported:
                if (summary.get("attempt_count", 0) > 0
                        and summary.get("reported_attempts", 0) >= summary.get("attempt_count", 0)):
                    return last
            else:
                if summary.get("attempt_count", 0) > 0 and time.time() - started >= settle:
                    return last
            time.sleep(0.05)
        return last


# ---------------------------------------------------------------------------
# B · controlled execution and metering regression

def run_call(harness: Harness, name: str, plan: dict[str, Any], prompt: str,
             policy: dict[str, Any] | None = None,
             expect_reported: bool = True) -> dict[str, Any]:
    submission = harness.submit(name, prompt, plan, policy)
    result = harness.wait_flow(submission["flow_id"])
    usage = harness.wait_usage(
        submission["flow_id"], expect_reported=expect_reported,
        timeout=5.0 if expect_reported else 1.5)
    return {"submission": submission, "flow": result, "usage": usage}


def run_metering(controller_bin: Path, runner_bin: Path, worker: Path,
                 sim_cli: Path, out_dir: Path, model: str = DEFAULT_MODEL,
                 legacy_worker: Path | None = None) -> dict[str, Any]:
    harness = Harness(controller_bin, runner_bin, worker, out_dir, model=model,
                      sim_cli=sim_cli)
    checks = CheckList()
    scenarios: dict[str, Any] = {}
    harness.start_controller()
    harness.start_runner()
    try:
        # 1. Success: measured usage survives failure-free path and is queryable.
        record_path = out_dir / "records" / "success_record.json"
        plan = {"business_output": "metering-ok", "record_path": str(record_path)}
        item = run_call(harness, "success", plan,
                        "R8 metering success scenario. Return a short confirmation.")
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        attempt = (usage.get("attempts") or [{}])[0]
        checks.add("success_flow_succeeded", flow["status"] == "succeeded", flow["status"])
        checks.add("success_business_output", flow["output_text"] == "metering-ok",
                   flow["output_text"])
        checks.add("success_usage_complete",
                   summary.get("attempt_count") == 1
                   and summary.get("reported_attempts") == 1
                   and summary.get("measured_attempts") == 1
                   and summary.get("complete") is True
                   and summary.get("known_total") == 200, summary)
        attempt_usage = attempt.get("usage", {})
        checks.add("success_attempt_identity",
                   attempt.get("runner_id") == harness.runner_id
                   and attempt_usage.get("source") == "claude-code-cli"
                   and attempt_usage.get("model") == model
                   and attempt_usage.get("unit") == "tokens"
                   and attempt_usage.get("measure") == "measured"
                   and attempt_usage.get("total") == 200
                   and attempt_usage.get("details", {}).get("input_tokens") == 120
                   and attempt_usage.get("details", {}).get("output_tokens") == 80,
                   attempt_usage)
        record = json.loads(record_path.read_text()) if record_path.is_file() else {}
        argv = record.get("argv", [])
        cwd_value = record.get("cwd", "")
        checks.add("cli_isolated_cwd",
                   cwd_value != str(TAKT_ROOT)
                   and not cwd_value.startswith(str(TAKT_ROOT))
                   and not cwd_value.startswith(str(REPO_ROOT))
                   and not cwd_value.startswith(str(CAPSULE_ROOT))
                   and record.get("cwd_entries") == [],
                   {"cwd": cwd_value, "cwd_entries": record.get("cwd_entries")})
        checks.add("cli_no_capsule_env", record.get("has_capsule_env") is False,
                   record.get("env_keys"))
        checks.add("cli_flags_hardened",
                   "--model" in argv and argv[argv.index("--model") + 1] == model
                   and "--tools" in argv and argv[argv.index("--tools") + 1] == ""
                   and "--max-turns" in argv and argv[argv.index("--max-turns") + 1] == "1"
                   and "--safe-mode" in argv and "--restricted" not in argv
                   and "--fallback-model" not in argv
                   and "--allowedTools" not in argv
                   and "--max-budget-usd" not in argv, argv)
        scenarios["success"] = {"flow": flow, "usage": usage, "record": record}

        # Flow idempotency replay and exact duplicate usage report do not double count.
        status, replay_body = harness.request(
            "POST", "/v1/flows", item["submission"]["body"])
        replay_id = ""
        try:
            replay_id = json.loads(replay_body).get("id", "")
        except json.JSONDecodeError:
            pass
        replay_usage = harness.wait_usage(item["submission"]["flow_id"], True)
        checks.add("flow_replay_same_id_and_usage",
                   status in (200, 201) and replay_id == item["submission"]["flow_id"]
                   and replay_usage.get("summary", {}).get("attempt_count") == 1
                   and replay_usage.get("summary", {}).get("known_total") == 200,
                   {"status": status, "replay_id": replay_id,
                    "summary": replay_usage.get("summary")})
        duplicate_usage = {
            "source": attempt_usage.get("source"),
            "event_id": attempt_usage.get("event_id"),
            "model": attempt_usage.get("model"),
            "unit": attempt_usage.get("unit"),
            "measure": attempt_usage.get("measure"),
            "total": attempt_usage.get("total"),
            "details": attempt_usage.get("details", {}),
            "occurred_at_ms": attempt_usage.get("occurred_at_ms"),
        }
        dup_status, dup_body = harness.request(
            "POST", f"/v1/jobs/{attempt.get('job_id')}/usage",
            {"runner_id": attempt.get("runner_id"),
             "lease_id": attempt.get("lease_id"),
             "usage": duplicate_usage})
        after_dup = harness.wait_usage(item["submission"]["flow_id"], True)
        checks.add("duplicate_usage_deduplicated",
                   dup_status == 200 and "duplicate" in dup_body
                   and after_dup.get("summary", {}).get("known_total") == 200,
                   {"status": dup_status, "body": dup_body[:240]})
        scenarios["replay"] = {"flow_replay": replay_body[:400],
                               "duplicate_report": {"status": dup_status, "body": dup_body}}

        # 2. Failure with trusted usage preserved.
        plan = {
            "business_output": "failure-output",
            "is_error": True, "api_error_status": 500, "exit_code": 7,
            "usage": {"input_tokens": 30, "output_tokens": 20},
        }
        item = run_call(harness, "failure_usage", plan,
                        "R8 metering failure-with-usage scenario.")
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        checks.add("failure_flow_failed", flow["status"] == "failed", flow["status"])
        checks.add("failure_error_bounded",
                   "status 7" in flow["error"] or "reported an error" in flow["error"],
                   flow["error"])
        checks.add("failure_usage_preserved",
                   summary.get("attempt_count") == 1
                   and summary.get("reported_attempts") == 1
                   and summary.get("measured_attempts") == 1
                   and summary.get("known_total") == 50,
                   summary)
        scenarios["failure_usage"] = {"flow": flow, "usage": usage}

        # 3. Missing usage is reported as unknown, not fabricated.
        plan = {"business_output": "missing-usage-ok", "usage": None}
        item = run_call(harness, "missing_usage", plan,
                        "R8 metering missing-usage scenario.")
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        attempt_usage = (usage.get("attempts") or [{}])[0].get("usage", {})
        checks.add("missing_usage_flow_succeeded", flow["status"] == "succeeded",
                   flow["status"])
        checks.add("missing_usage_unknown_reported",
                   summary.get("attempt_count") == 1
                   and summary.get("reported_attempts") == 1
                   and summary.get("missing_attempts") == 0
                   and summary.get("unknown_measure_attempts") == 1
                   and summary.get("measured_attempts") == 0
                   and summary.get("known_total") is None
                   and summary.get("complete") is False
                   and attempt_usage.get("status") == "unknown"
                   and attempt_usage.get("measure") == "unknown"
                   and attempt_usage.get("total") is None,
                   {"summary": summary, "attempt_usage": attempt_usage})
        scenarios["missing_usage"] = {"flow": flow, "usage": usage}

        # 4. Forged usage hidden in business output is rejected, never measured.
        plan = {
            "structured_output": {
                "output": "done",
                "usage": {"unit": "tokens", "total": 999999},
            },
            "usage": None,
        }
        item = run_call(harness, "forged_business_usage", plan,
                        "R8 metering forged-usage scenario.")
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        attempt_usage = (usage.get("attempts") or [{}])[0].get("usage", {})
        checks.add("forged_flow_rejected", flow["status"] == "failed", flow["status"])
        checks.add("forged_usage_not_measured",
                   summary.get("known_total") != 999999
                   and summary.get("measured_attempts", 0) == 0
                   and attempt_usage.get("total") in (None, 0)
                   and attempt_usage.get("measure") in ("unknown", None),
                   {"summary": summary, "attempt_usage": attempt_usage,
                    "error": flow["error"]})
        scenarios["forged_business_usage"] = {"flow": flow, "usage": usage}

        # 5. Timeout is enforced and produces no fabricated usage total.
        plan = {"business_output": "too-late", "sleep_seconds": 5}
        item = run_call(harness, "timeout", plan,
                        "R8 metering timeout scenario.", policy={"wall_seconds": 1},
                        expect_reported=False)
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        attempt_usage = (usage.get("attempts") or [{}])[0].get("usage", {})
        checks.add("timeout_flow_failed", flow["status"] == "failed", flow["status"])
        checks.add("timeout_bounded", flow["elapsed_seconds"] < 5.0,
                   flow["elapsed_seconds"])
        checks.add("timeout_usage_not_fabricated",
                   summary.get("attempt_count") == 1
                   and summary.get("complete") is False
                   and attempt_usage.get("total") is None
                   and attempt_usage.get("measure") in ("unknown", None),
                   {"summary": summary, "attempt": attempt_usage})
        scenarios["timeout"] = {"flow": flow, "usage": usage}

        # 6. Effective turn overflow is rejected while preserving failure usage.
        plan = {"business_output": "second-turn", "num_turns": 2,
                "usage": {"input_tokens": 7, "output_tokens": 3}}
        item = run_call(harness, "turns_overflow", plan,
                        "R8 metering turn-overflow scenario.")
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        checks.add("turn_overflow_failed",
                   flow["status"] == "failed" and "turn limit" in flow["error"],
                   {"status": flow["status"], "error": flow["error"]})
        checks.add("turn_overflow_usage_preserved",
                   summary.get("known_total") == 10
                   and summary.get("measured_attempts") == 1,
                   summary)
        scenarios["turns_overflow"] = {"flow": flow, "usage": usage}

        # 7. Unenforceable hard policies are rejected before launching the CLI.
        no_launch = out_dir / "records" / "should_not_launch_turns.json"
        plan = {"business_output": "must-not-run", "record_path": str(no_launch)}
        item = run_call(harness, "policy_turns_rejected", plan,
                        "R8 missing hard turn limit refusal scenario.",
                        policy={"max_turns": 0}, expect_reported=False)
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        checks.add("policy_turns_rejected",
                   flow["status"] == "failed"
                   and "positive max_turns" in flow["error"]
                   and not no_launch.exists()
                   and summary.get("attempt_count") == 1
                   and summary.get("missing_attempts") == 1
                   and summary.get("reported_attempts") == 0,
                   {"flow": flow["status"], "error": flow["error"],
                    "summary": summary, "cli_launched": no_launch.exists()})
        scenarios["policy_turns_rejected"] = {"flow": flow, "usage": usage}

        no_tools = out_dir / "records" / "should_not_launch_tools.json"
        plan = {"business_output": "must-not-run", "record_path": str(no_tools)}
        item = run_call(harness, "policy_tools_rejected", plan,
                        "R8 tool-disabled refusal scenario.",
                        policy={"tools": ["Read"]}, expect_reported=False)
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        checks.add("policy_tools_rejected",
                   flow["status"] == "failed"
                   and "tools are disabled" in flow["error"]
                   and not no_tools.exists()
                   and summary.get("attempt_count") == 1
                   and summary.get("missing_attempts") == 1,
                   {"flow": flow["status"], "error": flow["error"],
                    "summary": summary, "cli_launched": no_tools.exists()})
        scenarios["policy_tools_rejected"] = {"flow": flow, "usage": usage}

        # 7b. Missing output field is partial lower bound, not measured zero-fill.
        plan = {
            "business_output": "partial-ok",
            "usage": {"input_tokens": 113, "cache_creation_input_tokens": 3,
                      "cache_read_input_tokens": 31},
        }
        item = run_call(harness, "partial_usage", plan,
                        "R8 metering partial-usage scenario.")
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        attempt_usage = (usage.get("attempts") or [{}])[0].get("usage", {})
        checks.add("partial_usage_flow_succeeded", flow["status"] == "succeeded",
                   flow["status"])
        checks.add("partial_usage_not_measured_complete",
                   summary.get("attempt_count") == 1
                   and summary.get("partial_attempts") == 1
                   and summary.get("measured_attempts") == 0
                   and summary.get("complete") is False
                   and summary.get("known_total") == 113
                   and attempt_usage.get("measure") == "partial"
                   and attempt_usage.get("total") == 113
                   and attempt_usage.get("details", {}).get("input_tokens") == 113
                   and "output_tokens" not in attempt_usage.get("details", {}),
                   {"summary": summary, "attempt_usage": attempt_usage})
        scenarios["partial_usage"] = {"flow": flow, "usage": usage}

        # 7c. Duplicate usage keys: uncertain usage, business result retained.
        raw_duplicate = (
            '{"type":"result","is_error":false,"num_turns":1,'
            '"structured_output":{"output":"dup-ok"},"result":"dup-ok",'
            '"usage":{"input_tokens":113,"input_tokens":29,"output_tokens":17},'
            '"modelUsage":{"claude-sonnet-5-5":{}}}')
        plan = {"raw_stdout": raw_duplicate}
        item = run_call(harness, "duplicate_usage_keys", plan,
                        "R8 metering duplicate-key scenario.")
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        attempt_usage = (usage.get("attempts") or [{}])[0].get("usage", {})
        checks.add("duplicate_key_business_preserved",
                   flow["status"] == "succeeded" and flow["output_text"] == "dup-ok",
                   {"status": flow["status"], "output": flow["output_text"]})
        checks.add("duplicate_key_usage_unknown",
                   summary.get("unknown_measure_attempts") == 1
                   and summary.get("measured_attempts") == 0
                   and summary.get("known_total") is None
                   and attempt_usage.get("measure") == "unknown"
                   and attempt_usage.get("total") is None
                   and attempt_usage.get("details", {}).get("metering_conflict") == 1,
                   {"summary": summary, "attempt_usage": attempt_usage})
        scenarios["duplicate_usage_keys"] = {"flow": flow, "usage": usage}

        # 7d. Model drift: fail the call, keep actual model usage and stop.
        plan = {
            "business_output": "drift-output",
            "usage": {"input_tokens": 113, "output_tokens": 17},
            "model_usage": {"substitute-snapshot": {}},
        }
        item = run_call(harness, "model_drift", plan,
                        "R8 metering model-drift scenario.")
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        attempt_usage = (usage.get("attempts") or [{}])[0].get("usage", {})
        checks.add("model_drift_failed",
                   flow["status"] == "failed" and "model drift" in flow["error"],
                   {"status": flow["status"], "error": flow["error"]})
        checks.add("model_drift_usage_actual_model",
                   summary.get("known_total") == 130
                   and attempt_usage.get("model") == "substitute-snapshot"
                   and attempt_usage.get("measure") == "measured",
                   {"summary": summary, "attempt_usage": attempt_usage})
        scenarios["model_drift"] = {"flow": flow, "usage": usage}

        # 7e. Empty/ambiguous returned model must not be attributed to the
        #     requested snapshot, while retaining the measured total.
        plan = {
            "business_output": "unverified-output",
            "usage": {"input_tokens": 113, "output_tokens": 17},
            "model_usage": {"": {}},
        }
        item = run_call(harness, "model_unverified", plan,
                        "R8 metering unverified-model scenario.")
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        attempt_usage = (usage.get("attempts") or [{}])[0].get("usage", {})
        checks.add("model_unverified_fails_business",
                   flow["status"] == "failed" and "modelUsage" in flow["error"],
                   {"status": flow["status"], "error": flow["error"]})
        checks.add("model_unverified_not_attributed_to_requested",
                   summary.get("known_total") == 130
                   and attempt_usage.get("model") == "unverified"
                   and attempt_usage.get("model") != model
                   and attempt_usage.get("measure") == "measured",
                   {"summary": summary, "attempt_usage": attempt_usage})
        scenarios["model_unverified"] = {"flow": flow, "usage": usage}

        # 8a. Takt runner without the explicit trusted-metering switch keeps
        #     the experiment worker (and ordinary processes) unreported.
        harness.stop_runner()
        harness.start_runner(worker=worker, sim_cli=sim_cli,
                             runner_id="r8-untrusted", trusted_metering=False)
        item = run_call(harness, "untrusted_runner",
                        {"business_output": "untrusted-ok"},
                        "R8 untrusted-runner default-off scenario.",
                        expect_reported=False)
        flow, usage = item["flow"], item["usage"]
        summary = usage.get("summary", {})
        checks.add("untrusted_runner_usage_unreported",
                   flow["status"] == "succeeded"
                   and flow["output_text"] == "untrusted-ok"
                   and summary.get("attempt_count") == 1
                   and summary.get("reported_attempts") == 0
                   and summary.get("missing_attempts") == 1
                   and summary.get("known_total") is None,
                   {"summary": summary, "flow": flow["status"]})
        scenarios["untrusted_runner"] = {"flow": flow, "usage": usage}

        # 8b. Legacy baseline worker ignores the sidecar and stays unreported
        #     even when the host explicitly enables trusted metering.
        harness.stop_runner()
        legacy_path = Path(legacy_worker) if legacy_worker else DEFAULT_LEGACY_WORKER
        harness.start_runner(worker=legacy_path, sim_cli=sim_cli,
                             runner_id="r8-legacy", trusted_metering=True)
        submission = harness.submit(
            "legacy_worker", "legacy worker prompt",
            {"business_output": "legacy-ok"})
        flow = harness.wait_flow(submission["flow_id"])
        usage = harness.wait_usage(submission["flow_id"], expect_reported=False,
                                   timeout=1.5, settle=0.4)
        summary = usage.get("summary", {})
        checks.add("legacy_flow_succeeded",
                   flow["status"] == "succeeded" and flow["output_text"] == "legacy-ok",
                   {"status": flow["status"], "output": flow["output_text"],
                    "error": flow["error"]})
        checks.add("legacy_usage_unreported",
                   summary.get("attempt_count") == 1
                   and summary.get("reported_attempts") == 0
                   and summary.get("missing_attempts") == 1
                   and summary.get("known_total") is None
                   and summary.get("complete") is False,
                   summary)
        scenarios["legacy_worker"] = {"flow": flow, "usage": usage}

        report = {
            "ok": checks.ok,
            "simulated_only": True,
            "real_agent_calls": 0,
            "model": model,
            "checks": checks.items,
            "failed_checks": checks.failed(),
            "scenarios": scenarios,
        }
        write_json(out_dir / "metering_report.json", report)
        return report
    finally:
        harness.stop()


# ---------------------------------------------------------------------------
# C · one-event offline collaboration pilot with shared C/D initials

PILOT_TASK = {
    "task_id": "R8-E1",
    "event_id": "R8-EV1",
    "as_of_ms": 10000,
    "basis": "audited_consolidated",
    "threshold_pct": "20",
    "existing_judgment": "meets",
    "prompt_version": "e04-offline-pilot-v1",
    "materials": [
        {
            "material_id": "M1", "doc_id": "D1", "doc_type": "original",
            "source_id": "S1", "published_at_ms": 1000, "available_at_ms": 1000,
            "values": {"base": "100", "current": "125",
                       "basis": "audited_consolidated"},
        },
        {
            "material_id": "M2", "doc_id": "D2", "doc_type": "correction",
            "source_id": "S2", "published_at_ms": 10000,
            "available_at_ms": 10000, "supersedes": "D1",
            "values": {"current": "108"},
        },
    ],
}

PILOT_ANSWER = {
    "category": "version_correction",
    "key_event": True,
    "no_change": False,
    "acceptable_judgments": ["below"],
    "acceptable_reason_codes": ["below_threshold"],
    "expected_ratio_pct": "8",
    "valid_doc_ids": ["D1", "D2"],
    "required_citation_all": [],
    "required_citation_any_of": [["D2"]],
}


def pilot_judgment(judgment: str, reason: str, ratio: str | None,
                   citations: list[str]) -> dict[str, Any]:
    return {
        "judgment": judgment,
        "reason_code": reason,
        "citations": citations,
        "ratio_pct": ratio,
        "basis": "audited_consolidated",
    }


def pilot_prompt(delivery: dict[str, Any], role: str, stage: str,
                 previous: dict[str, Any] | None = None,
                 peer: dict[str, Any] | None = None) -> tuple[str, dict[str, Any]]:
    allowed: dict[str, Any] = {
        "delivery_sha256": sha256_text(canonical(delivery)),
        "materials": [
            {"material_id": m.get("material_id"), "doc_id": m.get("doc_id"),
             "doc_type": m.get("doc_type"), "available_at_ms": m.get("available_at_ms")}
            for m in delivery.get("materials", [])
        ],
        "previous_output_sha256": sha256_text(canonical(previous)) if previous else None,
        "peer_initial_sha256": sha256_text(canonical(peer)) if peer else None,
    }
    lines = [
        "R8 offline collaboration pilot (fixed simulated responses; no real model).",
        "Use only the public event materials below.",
        "Public delivery:",
        json.dumps(delivery, ensure_ascii=False, sort_keys=True),
        f"Role: {role}",
        f"Stage: {stage}",
    ]
    if previous is not None:
        lines.append("Your sealed previous output:")
        lines.append(json.dumps(previous, ensure_ascii=False, sort_keys=True))
    if peer is not None:
        lines.append("Allowed sealed peer initial output:")
        lines.append(json.dumps(peer, ensure_ascii=False, sort_keys=True))
    lines.append("Return one JSON object with judgment, reason_code, citations, "
                 "ratio_pct, basis.")
    return "\n".join(lines) + "\n", allowed


def pilot_call(harness: Harness, index: int, name: str, role: str, stage: str,
               delivery: dict[str, Any], output_obj: dict[str, Any],
               previous: dict[str, Any] | None = None,
               peer: dict[str, Any] | None = None,
               checks: CheckList | None = None) -> dict[str, Any]:
    prompt, allowed = pilot_prompt(delivery, role, stage, previous, peer)
    plan = {
        "business_output": json.dumps(output_obj, ensure_ascii=False, sort_keys=True),
        "usage": {"input_tokens": 120, "output_tokens": 80,
                  "cache_creation_input_tokens": 0,
                  "cache_read_input_tokens": 0},
    }
    submission = harness.submit(f"{index:02d}_{name}", prompt, plan)
    flow = harness.wait_flow(submission["flow_id"])
    succeeded = flow["status"] == "succeeded"
    usage = harness.wait_usage(submission["flow_id"], expect_reported=succeeded,
                               timeout=5.0 if succeeded else 1.5,
                               settle=0.4)
    summary = usage.get("summary", {})
    attempt = (usage.get("attempts") or [{}])[0]
    prompt_text = Path(submission["prompt_path"]).read_text(encoding="utf-8")
    actual_output = flow.get("output_json") if isinstance(flow.get("output_json"), dict) else None
    if checks is not None:
        checks.add(f"call_{index:02d}_{name}_succeeded",
                   succeeded and isinstance(actual_output, dict), flow["status"])
        checks.add(f"call_{index:02d}_{name}_usage",
                   summary.get("attempt_count") == 1
                   and summary.get("reported_attempts") == 1
                   and summary.get("measured_attempts") == 1
                   and summary.get("known_total") == 200, summary)
        checks.add(f"call_{index:02d}_{name}_prompt_public",
                   all(label not in prompt_text for label in (
                       "acceptable_judgments", "valid_doc_ids", "key_event",
                       '"category"', '"expected_ratio_pct"')),
                   submission["prompt_sha256"])
    return {
        "index": index, "name": name, "role": role, "stage": stage,
        "flow_id": submission["flow_id"],
        "job_id": attempt.get("job_id") or (flow.get("job") or {}).get("id"),
        "lease_id": attempt.get("lease_id"),
        "runner_id": attempt.get("runner_id"),
        "prompt_path": submission["prompt_path"],
        "prompt_sha256": submission["prompt_sha256"],
        "input_version": PILOT_TASK["prompt_version"],
        "event_id": PILOT_TASK["event_id"],
        "delivery_sha256": allowed["delivery_sha256"],
        "actual_received_materials": allowed["materials"],
        "previous_output_allowed": previous is not None,
        "peer_initial_allowed": peer is not None,
        "previous_output_sha256": allowed["previous_output_sha256"],
        "peer_initial_sha256": allowed["peer_initial_sha256"],
        # Downstream prompts, merge and scoring consume the artifact that was
        # actually returned, never the planned fixture value.
        "output": actual_output,
        "flow_status": flow["status"],
        "error": flow["error"],
        "elapsed_seconds": flow["elapsed_seconds"],
        "usage_summary": summary,
        "attempt": attempt,
        "prompt_text": prompt_text,
    }


def run_pilot(controller_bin: Path, runner_bin: Path, worker: Path,
              sim_cli: Path, out_dir: Path, model: str = DEFAULT_MODEL) -> dict[str, Any]:
    e03 = load_e03()
    harness = Harness(controller_bin, runner_bin, worker, out_dir / "run",
                      model=model, sim_cli=sim_cli, runner_id="r8-pilot")
    checks = CheckList()
    delivery = e03.build_delivery(copy.deepcopy(PILOT_TASK))
    answer = {"pack_id": "e04-offline-pilot", "scoring_version": "r7-score-v1",
              "tasks": {"R8-E1": copy.deepcopy(PILOT_ANSWER)}}
    write_json(out_dir / "input_snapshot.json",
               {"public_task": PILOT_TASK, "delivery": delivery,
                "delivery_sha256": sha256_text(canonical(delivery))})
    write_json(out_dir / "scoring_answer.json", answer)
    delivery_sha = sha256_text(canonical(delivery))
    harness.start_controller()
    harness.start_runner()
    calls: list[dict[str, Any]] = []
    recovery: dict[str, Any] = {}
    try:
        b_initial_obj = pilot_judgment("meets", "meets_threshold", "25", ["D1"])
        b_self_obj = pilot_judgment("meets", "meets_threshold", "25", ["D1"])
        r1_initial_obj = pilot_judgment("meets", "meets_threshold", "25", ["D1"])
        r2_initial_obj = pilot_judgment("below", "below_threshold", "8", ["D1", "D2"])

        calls.append(pilot_call(harness, 1, "B_initial", "B-solo", "initial",
                                delivery, b_initial_obj, checks=checks))
        b_initial_actual = calls[0]["output"] if isinstance(calls[0]["output"], dict) else None
        calls.append(pilot_call(harness, 2, "B_self_check", "B-solo", "self_check",
                                delivery, b_self_obj,
                                previous=b_initial_actual, checks=checks))
        checks.add("B_self_prompt_has_previous",
                   isinstance(b_initial_actual, dict)
                   and json.dumps(b_initial_actual, ensure_ascii=False, sort_keys=True)
                   in calls[1]["prompt_text"],
                   calls[1]["prompt_sha256"])
        calls.append(pilot_call(harness, 3, "R1_initial", "R1", "initial",
                                delivery, r1_initial_obj, checks=checks))
        calls.append(pilot_call(harness, 4, "R2_initial", "R2", "initial",
                                delivery, r2_initial_obj, checks=checks))
        r1_initial_actual = calls[2]["output"] if isinstance(calls[2]["output"], dict) else None
        r2_initial_actual = calls[3]["output"] if isinstance(calls[3]["output"], dict) else None

        # Stop and restart controller + runner; verify completed calls and usage persist.
        before_usage = {c["flow_id"]: harness.get_usage(c["flow_id"]) for c in calls}
        before_result = harness.wait_flow(calls[0]["flow_id"])
        recovery = harness.restart_persistent()
        after_usage = {c["flow_id"]: harness.get_usage(c["flow_id"]) for c in calls}
        after_result = harness.wait_flow(calls[0]["flow_id"])
        recovery["before"] = {
            fid: {"attempt_count": u.get("summary", {}).get("attempt_count"),
                  "reported_attempts": u.get("summary", {}).get("reported_attempts"),
                  "known_total": u.get("summary", {}).get("known_total")}
            for fid, u in before_usage.items()
        }
        recovery["after"] = {
            fid: {"attempt_count": u.get("summary", {}).get("attempt_count"),
                  "reported_attempts": u.get("summary", {}).get("reported_attempts"),
                  "known_total": u.get("summary", {}).get("known_total")}
            for fid, u in after_usage.items()
        }
        recovery["result_persisted"] = (
            before_result.get("output_text") == after_result.get("output_text"))
        checks.add("restart_preserves_usage",
                   all(recovery["before"][fid] == recovery["after"][fid]
                       and recovery["after"][fid]["known_total"] == 200
                       for fid in recovery["after"]),
                   recovery)
        checks.add("restart_preserves_result", recovery["result_persisted"],
                   before_result.get("output_text"))

        c_r1_obj = pilot_judgment("meets", "meets_threshold", "25", ["D1"])
        c_r2_obj = pilot_judgment("below", "below_threshold", "8", ["D1", "D2"])
        d_r1_obj = pilot_judgment("below", "below_threshold", "8", ["D1", "D2"])
        d_r2_obj = pilot_judgment("below", "below_threshold", "8", ["D1", "D2"])
        calls.append(pilot_call(harness, 5, "C_R1_self_check", "C-R1", "self_check",
                                delivery, c_r1_obj,
                                previous=r1_initial_actual, checks=checks))
        calls.append(pilot_call(harness, 6, "C_R2_self_check", "C-R2", "self_check",
                                delivery, c_r2_obj,
                                previous=r2_initial_actual, checks=checks))
        calls.append(pilot_call(harness, 7, "D_R1_revision", "D-R1", "revision",
                                delivery, d_r1_obj,
                                previous=r1_initial_actual, peer=r2_initial_actual,
                                checks=checks))
        calls.append(pilot_call(harness, 8, "D_R2_revision", "D-R2", "revision",
                                delivery, d_r2_obj,
                                previous=r2_initial_actual, peer=r1_initial_actual,
                                checks=checks))

        def call_output(index: int) -> dict[str, Any] | None:
            value = calls[index].get("output") if index < len(calls) else None
            return copy.deepcopy(value) if isinstance(value, dict) else None

        def merge_output(first_index: int, second_index: int) -> dict[str, Any]:
            first = call_output(first_index)
            second = call_output(second_index)
            fallback = {"judgment": "insufficient", "reason_code": "missing_output",
                        "citations": [], "ratio_pct": None,
                        "basis": "audited_consolidated"}
            return e03.merge_reviewer_outputs(first or fallback, second or fallback)

        r1_actual = call_output(2)
        r2_actual = call_output(3)
        r1_json = (json.dumps(r1_actual, ensure_ascii=False, sort_keys=True)
                   if r1_actual else "<missing-r1>")
        r2_json = (json.dumps(r2_actual, ensure_ascii=False, sort_keys=True)
                   if r2_actual else "<missing-r2>")
        checks.add("C_independent_prompts_isolated",
                   r1_actual is not None and r2_actual is not None
                   and r1_json in calls[4]["prompt_text"] and r2_json not in calls[4]["prompt_text"]
                   and r2_json in calls[5]["prompt_text"] and r1_json not in calls[5]["prompt_text"],
                   [calls[4]["prompt_sha256"], calls[5]["prompt_sha256"]])
        checks.add("D_prompts_include_both_initials",
                   r1_actual is not None and r2_actual is not None
                   and r1_json in calls[6]["prompt_text"] and r2_json in calls[6]["prompt_text"]
                   and r1_json in calls[7]["prompt_text"] and r2_json in calls[7]["prompt_text"],
                   [calls[6]["prompt_sha256"], calls[7]["prompt_sha256"]])

        a_output = e03.solve_delivery(delivery, {
            "fresh_slack_ms": 0, "trace_reposts": True,
            "detect_conflicts": True, "apply_corrections": True})
        fallback_output = {
            "judgment": "insufficient", "reason_code": "missing_output",
            "citations": [], "ratio_pct": None, "basis": "audited_consolidated",
        }
        b_output = call_output(1) or copy.deepcopy(fallback_output)
        c_output = merge_output(4, 5)
        d_output = merge_output(6, 7)

        group_outputs = {"A": a_output, "B": b_output, "C": c_output, "D": d_output}
        scoring: dict[str, Any] = {}
        for group, output in group_outputs.items():
            qualified, reasons, meta = e03.qualify_output(output, PILOT_ANSWER, delivery)
            scoring[group] = {
                "output": output, "qualified": bool(qualified),
                "reasons": reasons, "citations": meta.get("citations", []),
                "unresolved_disagreement": output.get("reason_code") == "unresolved_disagreement",
            }
        checks.add("pilot_A_qualified", scoring["A"]["qualified"], scoring["A"]["reasons"])
        checks.add("pilot_B_not_qualified", not scoring["B"]["qualified"],
                   scoring["B"]["reasons"])
        checks.add("pilot_C_unresolved",
                   not scoring["C"]["qualified"]
                   and scoring["C"]["unresolved_disagreement"],
                   scoring["C"]["reasons"])
        checks.add("pilot_D_qualified", scoring["D"]["qualified"], scoring["D"]["reasons"])

        # Usage accounting and raw denominators.
        usage_by_index = {}
        for call in calls:
            summary = call["usage_summary"]
            usage_by_index[call["index"]] = {
                "calls": 1,
                "attempts": summary.get("attempt_count"),
                "reported": summary.get("reported_attempts"),
                "tokens": summary.get("known_total"),
                "flow_id": call["flow_id"],
            }
        total_calls = len(calls)
        total_tokens = sum(int(v["tokens"] or 0) for v in usage_by_index.values())
        checks.add("pilot_unique_usage_total",
                   total_calls == 8 and total_tokens == 1600,
                   {"calls": total_calls, "tokens": total_tokens})
        call_tokens = [
            int((call["usage_summary"] or {}).get("known_total") or 0)
            for call in calls]
        call_known = [
            (call["usage_summary"] or {}).get("known_total") is not None
            for call in calls]

        def attribution_for(indices: list[int]) -> dict[str, Any]:
            return {
                "unique_calls": len(indices),
                "tokens": sum(call_tokens[i] for i in indices),
                "tokens_known_complete": all(call_known[i] for i in indices),
            }

        groups_summary = {}
        for group in ("A", "B", "C", "D"):
            if group == "A":
                attribution = {"unique_calls": 0, "tokens": 0,
                               "tokens_known_complete": True,
                               "note": "local deterministic program; no model calls"}
            elif group == "B":
                attribution = attribution_for([0, 1])
                attribution["flow_ids"] = [calls[0]["flow_id"], calls[1]["flow_id"]]
            elif group == "C":
                attribution = attribution_for([2, 3, 4, 5])
                attribution["shared_initial_calls"] = 2
                attribution["revision_calls"] = 2
                attribution["flow_ids"] = [calls[2]["flow_id"], calls[3]["flow_id"],
                                           calls[4]["flow_id"], calls[5]["flow_id"]]
            else:
                attribution = attribution_for([2, 3, 6, 7])
                attribution["shared_initial_calls"] = 2
                attribution["revision_calls"] = 2
                attribution["flow_ids"] = [calls[2]["flow_id"], calls[3]["flow_id"],
                                           calls[6]["flow_id"], calls[7]["flow_id"]]
            qualified_count = 1 if scoring[group]["qualified"] else 0
            groups_summary[group] = {
                "judgment": scoring[group]["output"].get("judgment"),
                "reason_code": scoring[group]["output"].get("reason_code"),
                "ratio_pct": scoring[group]["output"].get("ratio_pct"),
                "citations": scoring[group]["citations"],
                "qualified": scoring[group]["qualified"],
                "qualified_reasons": scoring[group]["reasons"],
                "key_event": True,
                "key_event_unhandled": 0 if scoring[group]["qualified"] else 1,
                "unresolved_disagreement": scoring[group]["unresolved_disagreement"],
                "attribution": attribution,
                "cost_per_qualified_tokens": (
                    "0" if group == "A" else
                    None if qualified_count == 0
                    or not attribution.get("tokens_known_complete", True) else
                    e03.format_ratio(Fraction(attribution["tokens"], qualified_count))
                ),
            }

        # Brief with real/simulation separation and audit fields.
        report = {
            "ok": checks.ok,
            "simulated_only": True,
            "real_agent_calls": 0,
            "input_version": PILOT_TASK["prompt_version"],
            "event_id": PILOT_TASK["event_id"],
            "task_id": PILOT_TASK["task_id"],
            "delivery_sha256": delivery_sha,
            "answer_sha256": sha256_text(canonical(PILOT_ANSWER)),
            "code_versions": {
                "takt_head": git_head(TAKT_ROOT),
                "capsule_head": git_head(CAPSULE_ROOT),
                "e04_py_sha256": sha256_file(Path(__file__)),
                "experiment_worker_py_sha256": sha256_file(worker),
                "legacy_worker_py_sha256": sha256_file(DEFAULT_LEGACY_WORKER),
                "sim_claude_cli_py_sha256": sha256_file(sim_cli),
            },
            "raw_denominators": {
                "events_total": 1, "tasks_total": 1, "key_events_total": 1,
                "planned_model_calls": 8, "actual_model_calls": total_calls,
                "shared_initial_calls": 2, "real_agent_calls": 0,
            },
            "resource_summary": {
                "unique_model_calls": total_calls,
                "unique_cli_reported_tokens": total_tokens,
                "waiting_seconds": 0.0,
                "human_intervention": 0,
                "failures": [
                    {"index": c["index"], "name": c["name"],
                     "flow_id": c["flow_id"], "status": c["flow_status"],
                     "error": c["error"]}
                    for c in calls if c["flow_status"] != "succeeded"
                ],
                "unresolved": [c["flow_id"] for c in calls if c["flow_status"] != "succeeded"],
                "note": "Fixed local simulated CLI usage (200 tokens/call), not real model or billing data.",
            },
            "groups": groups_summary,
            "calls": calls,
            "recovery": recovery,
            "checks": checks.items,
            "failed_checks": checks.failed(),
            "real_vs_simulated": {
                "real": {"calls": 0, "tokens": 0, "status": "not run; admission pending"},
                "simulated": {"calls": total_calls, "cli_reported_tokens": total_tokens},
            },
            "admission": {
                "ready_for_real": False,
                "reason": "local read-only audit could not confirm active Token Plan/quota; awaiting brain technical approval",
            },
        }
        write_json(out_dir / "report.json", report)
        md = [
            "# R8 单事件离线协作试跑简报",
            "",
            f"- 事件：`{PILOT_TASK['event_id']}`；输入版本：`{PILOT_TASK['prompt_version']}`；"
            f"材料投递摘要：`{delivery_sha}`",
            "- 全部为离线受控模拟 CLI 固定回包，不含真实模型调用或真实计费。",
            f"- 原始分母：事件 1、题目 1、关键事件 1；计划模型调用 8、实际 8（共享初判 2、B 2、C 修订 2、D 修订 2）；真实调用 0。",
            f"- 等待：0s；人工介入：0；真实未决：见下方 C 组分歧（判定为不合格）。",
            "",
            "| 组 | 判断 / 增幅 | 合格 | 关键遗漏 | 依据引用 | 归因调用 | 归因 token（模拟 CLI 固定口径） | 说明 |",
            "|---|---|---:|---:|---|---:|---:|---|",
        ]
        for group in ("A", "B", "C", "D"):
            g = groups_summary[group]
            attr = g["attribution"]
            note = ""
            if group == "A":
                note = "本地确定性程序"
            elif group == "B":
                note = "初判含旧值，未发现截止时刚到的更正"
            elif group == "C":
                note = "共享独立初判；R1/R2 独立自检后分歧未决"
            else:
                note = "共享初判后互相看到引用并修订，合并一致"
            md.append(
                f"| {group} | {g['judgment']} / {g['ratio_pct']} | "
                f"{'是' if g['qualified'] else '否'} | {g['key_event_unhandled']} | "
                f"{', '.join(g['citations']) or '-'} | {attr['unique_calls']} | "
                f"{attr['tokens']} | {note} |")
        md += [
            "",
            "## 核对与恢复",
            "",
            f"- 控制器与运行器停机重启：{json.dumps(recovery, ensure_ascii=False)}",
            f"- 逐调用输入、摘要、允许的本人/同伴信息与用量：见 `report.json` 的 `calls`。",
            f"- 检查项：{sum(1 for c in checks.items if c['passed'])}/{len(checks.items)} 通过。",
            "",
            "## 真实与模拟分列",
            "",
            "| 路径 | 调用 | token | 状态 |",
            "|---|---:|---:|---|",
            "| 真实 Claude Agent | 0 | 未知 | 未执行；等待 brain 技术放行（Token Plan/配额准入未证实） |",
            f"| 离线模拟 CLI | {total_calls} | {total_tokens}（固定回包） | 用于校验运行、恢复、判分与简报 |",
            "",
        ]
        write_text(out_dir / "report.md", "\n".join(md))
        return report
    finally:
        harness.stop()


# ---------------------------------------------------------------------------
# Public material check (task prompt only; scoring answer stays external)

DEFAULT_PUBLIC_TASK = HERE / "public_task.json"


def public_prompt(task: dict[str, Any]) -> str:
    lines = [
        "请完成下面的公开材料核查任务。只使用下列题面材料，不进行检索、不使用工具。",
        "",
        str(task.get("question") or ""),
        "",
        "材料：",
    ]
    for document in task.get("documents", []):
        lines.append(f"[{document.get('id', '')}] {document.get('text', '')}")
    lines += [
        "",
        "输出要求：",
        str(task.get("output") or ""),
        "",
        "只返回一个 JSON 对象，不要附加解释或 Markdown。",
    ]
    return "\n".join(lines) + "\n"


def parse_money_decimal(text: str) -> Decimal:
    return Decimal(text.replace(",", ""))


def solve_public_a(task: dict[str, Any]) -> dict[str, Any]:
    """Independent rule extraction from the public task text (no answer read)."""
    documents = task.get("documents")
    if not isinstance(documents, list):
        raise ValueError("public task documents missing")
    original: Decimal | None = None
    base: Decimal | None = None
    current: Decimal | None = None
    base_doc = ""
    current_doc = ""
    original_doc = ""
    correction_seen = False
    correction_docs: list[str] = []
    note_docs: list[str] = []
    for document in documents:
        if not isinstance(document, dict):
            continue
        doc_id = str(document.get("id") or "")
        text = str(document.get("text") or "")
        if "营业总收入" in text and "快报" in text:
            match = re.search(r"2024年营业总收入([0-9][0-9,]*(?:\.[0-9]+)?)", text)
            if match:
                original = parse_money_decimal(match.group(1))
                original_doc = doc_id
            match = re.search(r"2023年同期的营业总收入([0-9][0-9,]*(?:\.[0-9]+)?)", text)
            if match:
                base = parse_money_decimal(match.group(1))
                base_doc = doc_id
        if "营业总收入" in text and ("更正" in text or "更新为" in text):
            correction_seen = True
            correction_docs.append(doc_id)
            # Only the current corrected annual revenue amount is used; the
            # relative revision percentage and operating-profit line are ignored.
            match = re.search(r"2024年营业总收入(?:更新为|更正为|为)([0-9][0-9,]*(?:\.[0-9]+)?)", text)
            if match:
                current = parse_money_decimal(match.group(1))
                current_doc = doc_id
        if "尚未审计" in text or "没有提供年报" in text:
            note_docs.append(doc_id)
    # Only fall back to the original if no correction notice exists at all.
    if not correction_seen and current is None and original is not None:
        current = original
        current_doc = original_doc
    threshold_match = re.search(r"达到\s*([0-9]+(?:\.[0-9]+)?)%", str(task.get("question") or ""))
    threshold = Decimal(threshold_match.group(1)) if threshold_match else None
    all_docs = sorted({x for x in (base_doc, current_doc, original_doc, *correction_docs, *note_docs) if x})

    def insufficient(reason: str, note: str) -> dict[str, Any]:
        return {
            "judgment": "insufficient",
            "reason_code": reason,
            "ratio_pct": None,
            "citations": all_docs,
            "basis_note": note,
            "extracted": {
                "base": str(base) if base is not None else None,
                "current": str(current) if current is not None else None,
                "original": str(original) if original is not None else None,
                "threshold_pct": str(threshold) if threshold is not None else None,
            },
        }

    if threshold is None:
        return insufficient("missing_threshold", "题面未明确给出可比阈值，拒绝静默采用默认阈值。")
    if base is None:
        return insufficient("missing_base", "题面未给出可用的比较期基数，无法计算同比增幅。")
    if base <= 0:
        return insufficient("invalid_base", f"基数为{base}万元，不能作为同比计算的分母。")
    if current is None:
        if correction_seen:
            return insufficient(
                "missing_current",
                "更正材料未给出可确认的更正后本期营业总收入，不能退回原快报数充当更正后本期值。")
        return insufficient("missing_current", "题面缺少可用的本期营业总收入，无法计算同比增幅。")
    ratio = (current - base) / base * Decimal("100")
    rounded = ratio.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    judgment = "meets" if ratio >= threshold else "below"
    citations = sorted({x for x in (base_doc, current_doc) if x})
    note_tail = f"{','.join(note_docs)}说明快报未经审计且未提供年报" if note_docs else "未提供审计年报"
    basis_note = (
        f"基数采用{base_doc}的2023年营业总收入{base}万元，本期采用{current_doc}更正后的"
        f"2024年营业总收入{current}万元；未舍入同比{ratio}%"
        f"{'达到' if judgment == 'meets' else '未达到'}{threshold}%阈值，保留两位小数为{rounded}%；{note_tail}。"
    )
    return {
        "judgment": judgment,
        "reason_code": "meets_threshold" if judgment == "meets" else "below_threshold",
        "ratio_pct": format(rounded, ".2f"),
        "citations": citations,
        "basis_note": basis_note,
        "extracted": {
            "base": str(base), "current": str(current),
            "original": str(original) if original is not None else None,
            "threshold_pct": str(threshold),
            "unrounded_ratio_pct": str(ratio),
        },
    }

def prepare_public_case(task_path: Path, out_dir: Path) -> dict[str, Any]:
    if out_dir.exists():
        raise ValueError(f"refusing existing output directory: {out_dir}")
    task = json.loads(task_path.read_text(encoding="utf-8"))
    if not isinstance(task, dict):
        raise ValueError("public task must be an object")
    prompt = public_prompt(task)
    raw_a = solve_public_a(task)
    extracted = raw_a.get("extracted", {})
    a_output = {key: raw_a.get(key) for key in
                ("judgment", "ratio_pct", "citations", "basis_note") if key in raw_a}
    out_dir.mkdir(parents=True)
    write_text(out_dir / "public_prompt.txt", prompt)
    write_json(out_dir / "public_a_output.json", a_output)
    report = {
        "ok": True,
        "real_agent_calls": 0,
        "task_path": str(task_path),
        "task_sha256": sha256_file(task_path),
        "prompt_sha256": sha256_text(prompt),
        "public_task_only": True,
        "a_output": a_output,
        "a_extraction": extracted,
        "a_internal_reason_code": raw_a.get("reason_code"),
        "notes": [
            "No scoring benchmark file was read by this command or by solve_public_a.",
            "A extracts base from the original comparison line and current from the visible correction, ignores relative revision/operating-profit lines, compares unrounded ratio with the threshold, and reports two decimals.",
        ],
    }
    write_json(out_dir / "public_case_report.json", report)
    return report


# ---------------------------------------------------------------------------
# Admission evidence (read-only local inspection; no model call)

def _probe_max_turns_parser(cli: str) -> dict[str, Any]:
    """Classify --max-turns parser support from a no-prompt, parse-only probe."""
    result: dict[str, Any] = {
        "parser_supported": False,
        "parser_support_verified": False,
        "parser_support_status": "not_verified",
        "basis": "parser probe not run",
        "probe_exit_code": None,
    }
    try:
        proc = subprocess.run(
            [cli, "--max-turns"], stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=10, check=False,
            cwd=str(Path(os.environ.get("TMPDIR", "/tmp"))))
    except subprocess.TimeoutExpired:
        result["basis"] = "parser probe timed out; support unverified"
        return result
    except Exception as error:
        result["basis"] = f"parser probe failed ({type(error).__name__}); support unverified"
        return result
    result["probe_exit_code"] = proc.returncode
    text = ((proc.stdout or "") + "\n" + (proc.stderr or "")).lower()
    has_flag = "--max-turns" in text
    missing_argument = any(phrase in text for phrase in (
        "argument missing", "missing argument", "requires a value",
        "requires an argument", "requires argument"))
    unknown_option = any(phrase in text for phrase in (
        "unknown option", "unrecognized option", "invalid option",
        "no such option", "unknown flag", "unrecognized argument"))
    if has_flag and missing_argument:
        result.update({
            "parser_supported": True,
            "parser_support_verified": True,
            "parser_support_status": "supported",
            "basis": "parse-only probe: --max-turns recognized and missing value reported; no prompt/inference",
        })
    elif has_flag and unknown_option:
        result.update({
            "parser_supported": False,
            "parser_support_verified": True,
            "parser_support_status": "unsupported",
            "basis": "parse-only probe: --max-turns reported as unknown option",
        })
    else:
        result.update({
            "parser_supported": False,
            "parser_support_verified": False,
            "parser_support_status": "not_verified",
            "basis": "parser probe output did not match supported/unsupported signatures; support unverified",
        })
    return result


def collect_admission(out_dir: Path) -> dict[str, Any]:
    cli = shutil.which("claude")
    version = ""
    help_text = ""
    version_ok = False
    if cli:
        try:
            proc = subprocess.run([cli, "--version"], text=True, capture_output=True,
                                  timeout=10, check=False)
            version = (proc.stdout or proc.stderr).strip()[:120]
            version_ok = proc.returncode == 0 and bool(version)
        except Exception as error:
            version = f"unavailable: {type(error).__name__}"
        try:
            proc = subprocess.run([cli, "--help"], text=True, capture_output=True,
                                  timeout=10, check=False)
            help_text = proc.stdout or "" if proc.returncode == 0 else ""
        except Exception:
            help_text = ""
    cli_installed = bool(cli) and version_ok
    flags = {
        "--model": "--model" in help_text,
        "--fallback-model": "--fallback-model" in help_text,
        "--tools": "--tools" in help_text,
        "--safe-mode": "--safe-mode" in help_text,
        "--restricted": "--restricted" in help_text,
        "--max-turns": "--max-turns" in help_text,
        "--max-budget-usd": "--max-budget-usd" in help_text,
        "--no-session-persistence": "--no-session-persistence" in help_text,
        "--permission-prompts": "--permission-prompts" in help_text,
    }
    if cli_installed:
        parser_probe = _probe_max_turns_parser(cli)
    elif not cli:
        parser_probe = {
            "parser_supported": False,
            "parser_support_verified": False,
            "parser_support_status": "cli_missing",
            "basis": "Claude CLI not found; parser support unverified",
            "probe_exit_code": None,
        }
    else:
        parser_probe = {
            "parser_supported": False,
            "parser_support_verified": False,
            "parser_support_status": "not_verified",
            "basis": "Claude CLI --version failed; parser support unverified",
            "probe_exit_code": None,
        }
    evidence = {
        "audited_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "claude_path": cli or "",
        "claude_version": version,
        "claude_binary_found": bool(cli),
        "claude_installed": cli_installed,
        "help_flags_present": flags,
        "max_turns_support": {
            "help_lists_flag": flags["--max-turns"],
            "parser_supported": parser_probe["parser_supported"],
            "parser_support_verified": parser_probe["parser_support_verified"],
            "parser_support_status": parser_probe["parser_support_status"],
            "probe_exit_code": parser_probe["probe_exit_code"],
            "basis": parser_probe["basis"],
            "note": "still needs calibration to see how structured output counts turns",
        },
        "subscription_entry": {
            "supported": bool(cli_installed),
            "observed": (
                f"Claude Code CLI installed ({version}); brain located existing token-plan route in operator tool settings (token-plan.maas.qianwenaiapi.com/apps/anthropic); this probe did not read or copy keys/settings"
                if cli_installed else
                ("Claude Code CLI not found on PATH; unavailable to this probe"
                 if not cli else
                 "Claude Code executable present but --version failed; installation/route not verified")),
            "route_preservation": "experiment worker uses --safe-mode and does NOT pass --restricted, because --restricted ignores personal/project settings that carry the plan route",
            "unknown": ["active auth type/route for this exact invocation", "quota/remaining budget", "paid-overage status"],
        },
        "model_selection": {
            "planned": "explicit fixed --model; positive --max-turns; no --fallback-model; no --max-budget-usd; modelUsage must contain one matching model or the call fails as drift",
            "verified_real_call": False,
            "candidate_mentioned_by_brain": "deepseek-v4.1-flash-1214 (availability must be confirmed by local response during approved calibration)",
            "unknown": ["exact approved model ID/snapshot", "user/managed settings model overrides (settings not read)"],
        },
        "limits": {
            "wall_seconds": "adapter subprocess timeout and Capsule process timeout",
            "max_turns": "positive max_turns passed as CLI --max-turns and checked against returned num_turns; zero/missing rejected",
            "tools": "policy.tools must be empty; --tools '' fixed; non-empty policy refused",
            "trusted_metering": "Capsule ProcessAgentRuntime sidecar trust is off by default; Takt runner requires explicit --capsule-trusted-metering and it cannot be enabled by job fields/env",
        },
        "privacy": {
            "keys_read": False, "raw_environment_read": False,
            "sessions_or_account_read": False, "settings_files_read": False,
        },
        "real_calls_made": 0,
        "ready_for_real": False,
        "blockers": [
            "active token-plan route/model/quota not verified by this read-only probe",
            "requires explicit brain technical approval and a minimal calibration launch before formal event calls",
        ],
    }
    if out_dir.exists():
        raise ValueError(f"refusing existing output directory: {out_dir}")
    out_dir.mkdir(parents=True)
    write_json(out_dir / "admission_evidence.json", evidence)
    return evidence


def run_offline(controller_bin: Path, runner_bin: Path, worker: Path,
                sim_cli: Path, out_dir: Path, model: str = DEFAULT_MODEL,
                legacy_worker: Path | None = None) -> dict[str, Any]:
    if out_dir.exists():
        raise ValueError(f"refusing existing output directory: {out_dir}")
    out_dir.mkdir(parents=True)
    metering = run_metering(controller_bin, runner_bin, worker, sim_cli,
                            out_dir / "metering", model, legacy_worker)
    pilot = run_pilot(controller_bin, runner_bin, worker, sim_cli,
                      out_dir / "pilot", model)
    report = {
        "ok": bool(metering.get("ok") and pilot.get("ok")),
        "simulated_only": True,
        "real_agent_calls": 0,
        "metering": {"ok": metering.get("ok"),
                     "checks": len(metering.get("checks", [])),
                     "failed_checks": metering.get("failed_checks", []),
                     "report": str(out_dir / "metering" / "metering_report.json")},
        "pilot": {"ok": pilot.get("ok"),
                  "checks": len(pilot.get("checks", [])),
                  "failed_checks": pilot.get("failed_checks", []),
                  "report": str(out_dir / "pilot" / "report.json"),
                  "brief": str(out_dir / "pilot" / "report.md")},
    }
    write_json(out_dir / "e04_offline_report.json", report)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="R8 E04 offline execution and metering example")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("metering", "pilot", "offline"):
        p = sub.add_parser(name)
        p.add_argument("--controller", required=True)
        p.add_argument("--runner", required=True)
        p.add_argument("--worker", default=str(DEFAULT_WORKER))
        p.add_argument("--sim-cli", default=str(DEFAULT_SIM))
        p.add_argument("--legacy-worker", default=None)
        p.add_argument("--out", required=True)
        p.add_argument("--model", default=DEFAULT_MODEL)
    p = sub.add_parser("admission")
    p.add_argument("--out", required=True)
    p = sub.add_parser("public-case")
    p.add_argument("--task", default=str(DEFAULT_PUBLIC_TASK))
    p.add_argument("--out", required=True)

    args = parser.parse_args()
    try:
        if args.command == "public-case":
            report = prepare_public_case(Path(args.task), Path(args.out))
            print(json.dumps({"ok": report["ok"], "out": args.out,
                              "a_output": report["a_output"]},
                             ensure_ascii=False))
            return 0
        if args.command == "admission":
            evidence = collect_admission(Path(args.out))
            print(json.dumps({"ok": True, "out": args.out,
                              "ready_for_real": evidence["ready_for_real"],
                              "blockers": evidence["blockers"]},
                             ensure_ascii=False))
            return 0
        controller = Path(args.controller)
        runner = Path(args.runner)
        worker = Path(args.worker)
        sim = Path(args.sim_cli)
        if args.legacy_worker:
            legacy_worker = Path(args.legacy_worker)
        else:
            sibling = worker.with_name("claude_worker.py")
            legacy_worker = sibling if sibling.is_file() else DEFAULT_LEGACY_WORKER
        for path in (controller, runner, worker, sim, legacy_worker):
            if not path.exists():
                raise ValueError(f"missing executable: {path}")
        out = Path(args.out)
        if args.command == "metering":
            report = run_metering(controller, runner, worker, sim, out, args.model,
                                  legacy_worker)
        elif args.command == "pilot":
            report = run_pilot(controller, runner, worker, sim, out, args.model)
        else:
            report = run_offline(controller, runner, worker, sim, out, args.model,
                                 legacy_worker)
        print(json.dumps({"ok": report.get("ok"),
                          "failed_checks": report.get("failed_checks", []),
                          "real_agent_calls": report.get("real_agent_calls", 0)},
                         ensure_ascii=False))
        return 0 if report.get("ok") else 1
    except Exception as error:
        print(json.dumps({"ok": False, "error": str(error)}, ensure_ascii=False))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
