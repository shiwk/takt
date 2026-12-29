#!/usr/bin/env python3
"""Local deterministic analyst/reviewer worker for R9 Takt+Capsule execution.

Reads the Takt task envelope JSON from stdin, resolves the sealed public
prompt file, and computes a structured answer from the delivered documents.
It contains no fixed official answer and no simulation-plan/answer path.
"""

from __future__ import annotations

import json
import sys
import urllib.parse
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import team_model  # noqa: E402


def read_prompt(job: dict) -> dict:
    ref = job.get("prompt_ref") or job.get("promptRef") or ""
    if not ref:
        raise ValueError("prompt_ref missing from task envelope")
    parsed = urllib.parse.urlparse(str(ref))
    if parsed.scheme == "file":
        path = Path(urllib.parse.unquote(parsed.path))
    elif parsed.scheme:
        raise ValueError(f"prompt_ref must be a local file URI: {ref}")
    else:
        path = Path(str(ref))
    if not path.is_file():
        raise ValueError("sealed prompt file not found")
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("sealed prompt must be JSON object")
    return value


def main() -> int:
    try:
        raw = sys.stdin.read()
        job = json.loads(raw)
        if not isinstance(job, dict):
            raise ValueError("task envelope must be object")
        packet = read_prompt(job)
        answer = team_model.answer_for_packet(packet)
        if job.get("job_id"):
            answer["worker_job_id"] = job.get("job_id")
        if job.get("lease_id"):
            answer["worker_lease_id"] = job.get("lease_id")
        print(json.dumps(answer, ensure_ascii=False, sort_keys=True))
        return 0
    except Exception as error:
        print(f"e05 local worker: {type(error).__name__}: {str(error)[:200]}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
