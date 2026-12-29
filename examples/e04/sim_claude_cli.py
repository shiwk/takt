#!/usr/bin/env python3
"""Local simulated Claude CLI for R8 offline execution and metering drills.

This program never calls a model or the network.  It imitates the envelope
shape expected by Capsule's Claude adapter, driven by a fixed response plan
referenced from a line in the prompt:

    E04_SIM_PLAN=/absolute/path/to/plan.json

The plan is a local test fixture.  It is only used by the offline
collaboration and metering examples; a real prompt does not contain this line.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

DEFAULT_USAGE = {
    "input_tokens": 120,
    "output_tokens": 80,
    "cache_creation_input_tokens": 10,
    "cache_read_input_tokens": 20,
}


def read_plan(prompt: str) -> tuple[str, dict[str, Any] | None]:
    match = re.search(r"^E04_SIM_PLAN=(.+)$", prompt, re.MULTILINE)
    if not match:
        return "", None
    path = match.group(1).strip()
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return path, None
    return path, value if isinstance(value, dict) else None


def main() -> int:
    raw = sys.stdin.read()
    plan_path, plan = read_plan(raw)
    if plan is None:
        plan = {}

    record_path = plan.get("record_path")
    if isinstance(record_path, str) and record_path:
        record = {
            "argv": sys.argv[1:],
            "cwd": os.getcwd(),
            "cwd_entries": sorted(os.listdir(os.getcwd())),
            "stdin_sha256": hashlib.sha256(raw.encode("utf-8")).hexdigest(),
            "stdin": raw,
            "env_keys": sorted(os.environ.keys()),
            "has_capsule_env": any(k.startswith("CAPSULE_") for k in os.environ),
            "plan_path": plan_path,
        }
        try:
            record_dir = os.path.dirname(record_path)
            if record_dir:
                os.makedirs(record_dir, exist_ok=True)
            Path(record_path).write_text(
                json.dumps(record, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8")
        except OSError:
            pass

    sleep_seconds = plan.get("sleep_seconds", 0)
    if isinstance(sleep_seconds, (int, float)) and sleep_seconds > 0:
        time.sleep(float(sleep_seconds))

    if isinstance(plan.get("raw_stdout"), str):
        sys.stdout.write(plan["raw_stdout"])
        if not plan["raw_stdout"].endswith("\n"):
            sys.stdout.write("\n")
        return int(plan.get("exit_code", 0))

    model = plan.get("model") or "claude-sonnet-5-5"
    if "structured_output" in plan:
        structured = plan["structured_output"]
    else:
        business = plan.get("business_output", "SIM_OK")
        if not isinstance(business, str):
            business = json.dumps(business, ensure_ascii=False)
        structured = {"output": business}

    envelope: dict[str, Any] = {
        "type": "result",
        "subtype": "success" if not plan.get("is_error") else "error",
        "is_error": bool(plan.get("is_error", False)),
        "num_turns": plan.get("num_turns", 1),
        "structured_output": structured,
        "result": structured.get("output", "") if isinstance(structured, dict) else "",
        "duration_ms": plan.get("duration_ms", 15),
        "duration_api_ms": plan.get("duration_api_ms", 12),
        "total_cost_usd": plan.get("total_cost_usd", 0.001),
    }
    if plan.get("api_error_status") is not None:
        envelope["api_error_status"] = plan.get("api_error_status")
    if "usage" in plan:
        if plan["usage"] is not None:
            envelope["usage"] = plan["usage"]
    else:
        envelope["usage"] = dict(DEFAULT_USAGE)
    if "model_usage" in plan:
        if plan["model_usage"] is not None:
            envelope["modelUsage"] = plan["model_usage"]
    else:
        envelope["modelUsage"] = {model: {}}

    print(json.dumps(envelope, ensure_ascii=False))
    return int(plan.get("exit_code", 0))


if __name__ == "__main__":
    raise SystemExit(main())
