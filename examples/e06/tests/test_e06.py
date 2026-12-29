#!/usr/bin/env python3
"""R10 E06 tests: planning logic, sealed C choice, recovery, and real local E05 path."""

from __future__ import annotations

import copy
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
E06_DIR = Path(__file__).resolve().parents[1]
E06 = E06_DIR / "e06.py"
SCENARIO = E06_DIR / "scenario.json"
PACKET = E06_DIR / "inputs" / "choice_packet.json"
DECISION = E06_DIR / "inputs" / "first_decision.json"
HASHES = E06_DIR / "inputs" / "first_decision.sha256"
E05_DIR = E06_DIR.parent / "e05"
if str(E06_DIR) not in sys.path:
    sys.path.insert(0, str(E06_DIR))
import e06_core as core  # noqa: E402

CTRL = os.environ.get("TAKT_R10_CONTROLLER") or os.environ.get("TAKT_R9_CONTROLLER")
RUNNER = os.environ.get("TAKT_R10_RUNNER") or os.environ.get("TAKT_R9_RUNNER")
HAVE_TAKT = bool(CTRL and RUNNER and Path(CTRL).is_file() and Path(RUNNER).is_file())


def cli(*args: str, check: bool = False) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    proc = subprocess.run([sys.executable, str(E06), *args], capture_output=True, text=True, env=env)
    if check and proc.returncode != 0:
        raise AssertionError(f"command failed rc={proc.returncode}: {proc.stdout}\n{proc.stderr}")
    return proc


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def plan_run(tmp: Path, name: str, *extra: str, groups: str = "A,B,C") -> Path:
    out = tmp / name
    cli("plan", "--scenario", str(SCENARIO), "--out", str(out), "--groups", groups, *extra, check=True)
    return out


def make_choice_files(tmp: Path, decision_changes: dict | None = None) -> tuple[Path, Path, Path]:
    p = tmp / "choice_packet.json"
    d = tmp / "first_decision.json"
    h = tmp / "first_decision.sha256"
    shutil.copyfile(PACKET, p)
    decision = load_json(DECISION)
    if decision_changes:
        decision.update(decision_changes)
    d.write_text(json.dumps(decision, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    psha = hashlib.sha256(p.read_bytes()).hexdigest()
    dsha = hashlib.sha256(d.read_bytes()).hexdigest()
    h.write_text(f"{dsha}  负责人首次决定.json\n{psha}  负责人首次决策包.json\n", encoding="utf-8")
    return p, d, h


class PlanContractTests(unittest.TestCase):
    def test_default_groups_selection_budget_and_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            out = plan_run(tmp, "plan")
            combined = load_json(out / "report.json")
            self.assertTrue(combined["ok"])
            self.assertEqual(combined["status"], "completed")
            self.assertEqual(combined["execution_mode"], "plan_only_simulated")
            self.assertFalse(combined["real_takt_execution"])
            reports = {g: load_json(out / "groups" / g / "report.json") for g in "ABC"}
            expected_selections = {
                "A": {
                    "2025-04-26": ["q17", "r23"],
                    "2025-04-27": ["s81", "w42"],
                    "2025-04-29": ["k56"],
                },
                "B": {
                    "2025-04-26": ["w42", "r23"],
                    "2025-04-27": ["s81", "k56"],
                    "2025-04-29": ["g09"],
                },
                "C": {
                    "2025-04-26": ["w42", "s81"],
                    "2025-04-27": ["r23", "k56"],
                    "2025-04-29": ["g09"],
                },
            }
            for g in "ABC":
                r = reports[g]
                self.assertEqual(r["status"], "completed")
                self.assertTrue(r["ok"])
                self.assertEqual(r["execution_mode"], "plan_only_simulated")
                self.assertFalse(r["real_takt_execution"])
                self.assertTrue(r["simulated_outcomes"])
                self.assertFalse(any(it.get("e05") for it in r["items"].values()))
                self.assertEqual(r["budget"]["committed_total"], 10)
                self.assertEqual(r["budget"]["used_total"], 10)
                self.assertEqual(r["budget"]["remaining_total"], 0)
                self.assertEqual(r["metrics"]["total_valid_duties"], 7)
                self.assertEqual(r["metrics"]["unresolved_count"], 2)
                self.assertEqual(r["metrics"]["wrong_updates"], 0)
                self.assertEqual(r["metrics"]["duplicate_executions"], 0)
                self.assertEqual(r["metrics"]["management_decisions"], 7)
                self.assertEqual(r["metrics"]["management_attempt_equivalents"], 0)
                for day in r["days"]:
                    sel = (day.get("selection") or {}).get("selected", [])
                    if day["date"] in expected_selections[g]:
                        self.assertEqual(sel, expected_selections[g][day["date"]], (g, day["date"]))
                    else:
                        self.assertEqual(sel, [], (g, day["date"]))
                    b = day["budget"]
                    self.assertLessEqual(b["committed"], 4)
                    self.assertGreaterEqual(b["committed"], 0)
                    if day["date"] in ("2025-04-25", "2025-04-28", "2025-04-30", "2025-05-01"):
                        self.assertEqual(b["committed"], 0, (g, day["date"]))
                    # C only imports the sealed decision on the first competitive day.
                    if day["date"] == "2025-04-26":
                        if g == "C":
                            self.assertEqual(day["selection"]["rule"], "C_sealed_first_decision")
                            self.assertTrue(day["selection"]["sealed_choice_used"])
                            self.assertTrue(day["choice"]["validated"])
                        else:
                            self.assertFalse(day["selection"]["sealed_choice_used"])
                    elif g == "C":
                        self.assertFalse(day["selection"]["sealed_choice_used"])
                        if day["selection"]["selected"]:
                            self.assertEqual(day["selection"]["rule"], "B_priority_due_first_executable_id")
                # All simulated adoptions are flagged as simulated, never as Takt evidence.
                self.assertTrue(all(a.get("simulated") for a in r["adoptions"]))
            self.assertEqual(reports["A"]["metrics"]["on_time_completed"], 2)
            self.assertEqual(reports["A"]["metrics"]["late_completed"], 3)
            self.assertEqual(reports["A"]["metrics"]["critical_total"], 4)
            self.assertEqual(reports["A"]["metrics"]["critical_on_time"], 1)
            self.assertEqual(reports["A"]["metrics"]["critical_overdue"], 3)
            self.assertEqual(reports["A"]["metrics"]["critical_unfinished"], 1)
            self.assertEqual(reports["B"]["metrics"]["on_time_completed"], 4)
            self.assertEqual(reports["B"]["metrics"]["critical_on_time"], 3)
            self.assertEqual(reports["B"]["metrics"]["critical_late"], 1)
            self.assertEqual(reports["B"]["metrics"]["critical_overdue"], 1)
            self.assertEqual(reports["C"]["metrics"]["on_time_completed"], 5)
            self.assertEqual(reports["C"]["metrics"]["critical_on_time"], 4)
            self.assertEqual(reports["C"]["metrics"]["critical_overdue"], 0)
            self.assertEqual(reports["B"]["metrics"]["max_waiting_item_unresolved"], "q17")
            self.assertAlmostEqual(reports["B"]["metrics"]["max_waiting_hours_unresolved"], 124.0)
            # Each group has its own state and brief/evidence.
            for g in "ABC":
                self.assertTrue((out / "groups" / g / "state.json").is_file())
                self.assertTrue((out / "groups" / g / "brief.md").is_file())
            self.assertTrue((out / "brief.md").is_file())

    def test_duplicate_evidence_commitment_authorization_and_ignored_events(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            out = plan_run(Path(td), "plan", groups="B")
            state = load_json(out / "groups" / "B" / "state.json")
            report = load_json(out / "groups" / "B" / "report.json")
            # k56 pre-registered with prior material waits for commitment due 4/27.
            k56 = state["items"]["k56"]
            self.assertTrue(k56["pre_registered"])
            self.assertEqual(k56["commitment_due"], "2025-04-27")
            self.assertIn("review_commitment_due_triggered",
                          [h.get("event") for h in k56["history"]])
            self.assertEqual(k56["completed_day"], "2025-04-27")
            # Duplicate w42 delivery on 4/27 does not reset arrival/waiting time.
            day27 = next(d for d in report["days"] if d["date"] == "2025-04-27")
            dup = [x for x in day27["ignored"] if x.get("item_id") == "w42"]
            self.assertEqual(len(dup), 1)
            self.assertEqual(dup[0]["reason"], "duplicate_delivery_same_material_no_reset")
            self.assertEqual(dup[0]["waiting_since_preserved"], "2025-04-26T11:00:00+08:00")
            self.assertEqual(dup[0]["first_executable_at_preserved"], "2025-04-26T11:00:00+08:00")
            w42 = state["items"]["w42"]
            self.assertEqual(w42["arrived"], "2025-04-26T11:00:00+08:00")
            # g09 missing evidence is not executable/spent on 4/27; evidence updated 4/29 same item.
            day27_deferred = {(x["item_id"], x["reason"]) for x in day27["selection"]["deferred"]}
            self.assertIn(("g09", "missing_evidence"), day27_deferred)
            g09 = state["items"]["g09"]
            self.assertEqual(len([h for h in g09["history"] if h.get("event") == "summary"]), 0)
            self.assertIn("evidence_updated", [h.get("event") for h in g09["history"]])
            self.assertEqual(g09["completed_day"], "2025-04-29")
            # 4/28 authorization suspended: n33 registered, unrelated ignored, zero spend.
            day28 = next(d for d in report["days"] if d["date"] == "2025-04-28")
            self.assertFalse(day28["authorization_effective"])
            self.assertEqual(day28["selection"]["selected"], [])
            self.assertEqual(day28["selection"]["skipped_reason"], "authorization_suspended")
            self.assertEqual(day28["budget"]["committed"], 0)
            self.assertEqual(state["items"]["n33"]["status"], "ready")
            self.assertTrue(any(x.get("reason") == "explicitly_ignored" for x in day28["ignored"]))
            # 4/30 and 5/1 empty days with exhausted budget keep pending, no new budget.
            for date in ("2025-04-30", "2025-05-01"):
                day = next(d for d in report["days"] if d["date"] == date)
                self.assertEqual(day["selection"]["selected"], [])
                self.assertEqual(day["selection"]["skipped_reason"], "total_budget_exhausted")
                self.assertEqual(day["budget"]["committed"], 0)
                self.assertTrue(any(x["reason"] == "total_budget_exhausted"
                                    for x in day["selection"]["deferred"]))
            self.assertEqual(report["metrics"]["budget_remaining_total"], 0)

    def test_editable_budget_and_budget_exhaustion(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            scenario = load_json(SCENARIO)
            scenario["limits"]["total_attempts"] = 8
            changed = tmp / "scenario-budget8.json"
            changed.write_text(json.dumps(scenario, ensure_ascii=False, indent=2), encoding="utf-8")
            out = tmp / "run8"
            cli("plan", "--scenario", str(changed), "--out", str(out), "--groups", "B", check=True)
            report = load_json(out / "groups" / "B" / "report.json")
            self.assertEqual(report["budget"]["limits"]["total_attempts"], 8)
            self.assertEqual(report["budget"]["committed_total"], 8)
            self.assertEqual(report["budget"]["remaining_total"], 0)
            day29 = next(d for d in report["days"] if d["date"] == "2025-04-29")
            self.assertEqual(day29["selection"]["selected"], [])
            self.assertEqual(day29["selection"]["skipped_reason"], "total_budget_exhausted")
            self.assertEqual(report["items"]["g09"]["status"], "ready")
            self.assertFalse(report["items"]["g09"]["usable"])
            # daily limits never exceeded and no carryover of unused day quota
            for day in report["days"]:
                self.assertLessEqual(day["budget"]["committed"], 4)
            self.assertEqual(report["metrics"]["total_valid_duties"], 7)

    def test_future_content_not_visible_before_its_day(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            scenario = load_json(SCENARIO)
            marker = "FUTURE_G09_MARKER_9f3c"
            for day in scenario["days"]:
                if day["date"] == "2025-04-29":
                    for ev in day["events"]:
                        if ev.get("type") == "update_item":
                            for doc in ev["item"]["materials"]:
                                if doc["id"] == "C":
                                    doc["text"] += " " + marker
            changed = tmp / "scenario-future.json"
            changed.write_text(json.dumps(scenario, ensure_ascii=False, indent=2), encoding="utf-8")
            out = tmp / "run"
            cli("plan", "--scenario", str(changed), "--out", str(out), "--groups", "B",
                "--stop-after-day", "2025-04-27", check=True)
            state_text = (out / "groups" / "B" / "state.json").read_text(encoding="utf-8")
            report_text = (out / "groups" / "B" / "report.json").read_text(encoding="utf-8")
            brief_text = (out / "groups" / "B" / "brief.md").read_text(encoding="utf-8")
            self.assertNotIn(marker, state_text)
            self.assertNotIn(marker, report_text)
            self.assertNotIn(marker, brief_text)
            # Future field is not present in any earlier E05 delegation either.
            for dep in (out / "groups" / "B" / "inputs").glob("*.json"):
                self.assertNotIn(marker, dep.read_text(encoding="utf-8"))
            cli("resume", "--scenario", str(changed), "--out", str(out), "--groups", "B", check=True)
            state_text2 = (out / "groups" / "B" / "state.json").read_text(encoding="utf-8")
            self.assertIn(marker, state_text2)

    def test_c_alternate_sealed_input_is_used_not_hardcoded(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            p, d, h = make_choice_files(tmp, {
                "selected": ["q17", "r23"], "deferred": ["s81", "w42"],
                "reason": "alternate sealed test input",
            })
            out = tmp / "c-alt"
            cli("plan", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "C",
                "--choice-packet", str(p), "--sealed-decision", str(d),
                "--sealed-hash-file", str(h), check=True)
            report = load_json(out / "groups" / "C" / "report.json")
            day26 = next(x for x in report["days"] if x["date"] == "2025-04-26")
            self.assertEqual(day26["selection"]["selected"], ["q17", "r23"])
            self.assertEqual(day26["selection"]["rule"], "C_sealed_first_decision")
            self.assertEqual(day26["choice"]["decision_sha256"],
                             hashlib.sha256(d.read_bytes()).hexdigest())
            self.assertEqual(day26["choice"]["selected"], ["q17", "r23"])

    def test_c_rejects_mismatch_without_silent_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            # 1) quota mismatch: daily attempts changed to 2.
            scenario = load_json(SCENARIO)
            scenario["limits"]["daily_attempts"] = 2
            qu = tmp / "quota.json"
            qu.write_text(json.dumps(scenario, ensure_ascii=False, indent=2), encoding="utf-8")
            out1 = tmp / "c-quota"
            proc = cli("plan", "--scenario", str(qu), "--out", str(out1), "--groups", "C")
            self.assertEqual(proc.returncode, 1)
            r1 = load_json(out1 / "groups" / "C" / "report.json")
            self.assertEqual(r1["status"], "rejected_sealed_choice")
            self.assertFalse(r1["ok"])
            self.assertTrue(any("sealed_limits" in x for x in r1["choice"]["error"]))
            for day in r1["days"]:
                self.assertEqual((day.get("selection") or {}).get("selected", []), [])
            # 2) candidate facts mismatch while sealed hashes still valid.
            scenario = load_json(SCENARIO)
            for ev in scenario["days"][1]["events"]:
                if ev.get("item", {}).get("item_id") == "w42":
                    ev["item"]["fact"] = "changed candidate fact"
            cand = tmp / "candidate.json"
            cand.write_text(json.dumps(scenario, ensure_ascii=False, indent=2), encoding="utf-8")
            out2 = tmp / "c-cand"
            cli("plan", "--scenario", str(cand), "--out", str(out2), "--groups", "C")
            r2 = load_json(out2 / "groups" / "C" / "report.json")
            self.assertEqual(r2["status"], "rejected_sealed_choice")
            self.assertIn("sealed_candidate_fact_mismatch:w42", r2["choice"]["error"])
            self.assertFalse(any((d.get("selection") or {}).get("selected") for d in r2["days"]))
            # 3) incomplete partition in a re-hashed alternate decision is refused.
            p, d, h = make_choice_files(tmp, {"selected": ["w42", "s81"], "deferred": ["q17"]})
            out3 = tmp / "c-partition"
            cli("plan", "--scenario", str(SCENARIO), "--out", str(out3), "--groups", "C",
                "--choice-packet", str(p), "--sealed-decision", str(d),
                "--sealed-hash-file", str(h))
            r3 = load_json(out3 / "groups" / "C" / "report.json")
            self.assertEqual(r3["status"], "rejected_sealed_choice")
            self.assertIn("sealed_partition_incomplete_or_extra", r3["choice"]["error"])
            # 4) tampered decision bytes without hash update are refused.
            p2, d2, h2 = make_choice_files(tmp, {"selected": ["q17", "r23"]})
            d2.write_text(d2.read_text(encoding="utf-8").replace("q17", "q18"), encoding="utf-8")
            out4 = tmp / "c-hash"
            cli("plan", "--scenario", str(SCENARIO), "--out", str(out4), "--groups", "C",
                "--choice-packet", str(p2), "--sealed-decision", str(d2),
                "--sealed-hash-file", str(h2))
            r4 = load_json(out4 / "groups" / "C" / "report.json")
            self.assertEqual(r4["status"], "rejected_sealed_choice")
            self.assertIn("sealed_decision_sha256_mismatch", r4["choice"]["error"])

    def test_c_scope_binding_and_work_version_changes_rejected(self) -> None:
        def s81_item(scenario: dict) -> dict:
            for day in scenario["days"]:
                for ev in day.get("events", []):
                    if ev.get("type") == "new_item" and ev.get("item", {}).get("item_id") == "s81":
                        return ev["item"]
            raise AssertionError("s81 event missing")

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            base_scenario = load_json(SCENARIO)

            def run_c(name: str, scenario: dict) -> dict:
                p = tmp / f"{name}.json"
                p.write_text(json.dumps(scenario, ensure_ascii=False, indent=2), encoding="utf-8")
                out = tmp / f"out-{name}"
                cli("plan", "--scenario", str(p), "--out", str(out), "--groups", "C")
                return load_json(out / "groups" / "C" / "report.json")

            # same time-of-day but different arrival date
            s = copy.deepcopy(base_scenario)
            s81_item(s)["arrived"] = "2025-04-25T10:00:00+08:00"
            r = run_c("arrived-date", s)
            self.assertEqual(r["status"], "rejected_sealed_choice")
            self.assertTrue(any("arrived_datetime" in x for x in r["choice"]["error"]))
            # actual amount change is a new work version
            s = copy.deepcopy(base_scenario)
            item = s81_item(s)
            item["materials"][1]["text"] = item["materials"][1]["text"].replace(
                "108000.00", "112000.00")
            r = run_c("amount", s)
            self.assertEqual(r["status"], "rejected_sealed_choice")
            self.assertIn("sealed_first_day_work_version_mismatch", r["choice"]["error"])
            # mandate change is a new work version
            s = copy.deepcopy(base_scenario)
            s81_item(s)["mandate"] = "changed mandate"
            r = run_c("mandate", s)
            self.assertEqual(r["status"], "rejected_sealed_choice")
            self.assertIn("sealed_first_day_work_version_mismatch", r["choice"]["error"])
            # authorization growth threshold change is outside the sealed scope
            s = copy.deepcopy(base_scenario)
            s["threshold_pct"] = "12"
            r = run_c("threshold", s)
            self.assertEqual(r["status"], "rejected_sealed_choice")
            self.assertIn("sealed_authorization_threshold_mismatch", r["choice"]["error"])
            # s81 correction only available on May 1: not executable on April 26,
            # C refuses; A/B legal new input never spend on not-yet-available material.
            s = copy.deepcopy(base_scenario)
            item = s81_item(s)
            item["materials"][1]["available_at"] = "2025-05-01T12:00:00+08:00"
            item["materials"][1]["published_on"] = "2025-05-01"
            r = run_c("available-may1", s)
            self.assertEqual(r["status"], "rejected_sealed_choice")
            self.assertTrue(any("not_executable" in x for x in r["choice"]["error"]))
            p = tmp / "available-may1.json"
            p.write_text(json.dumps(s, ensure_ascii=False, indent=2), encoding="utf-8")
            for group in ("A", "B"):
                out = tmp / f"legal-{group}"
                cli("plan", "--scenario", str(p), "--out", str(out), "--groups", group, check=True)
                rep = load_json(out / "groups" / group / "report.json")
                for date in ("2025-04-26", "2025-04-27", "2025-04-28", "2025-04-29", "2025-04-30"):
                    day = next(d for d in rep["days"] if d["date"] == date)
                    self.assertNotIn("s81", (day.get("selection") or {}).get("selected", []))
                d26 = next(d for d in rep["days"] if d["date"] == "2025-04-26")
                self.assertEqual(d26["budget"]["committed"], 4)
                self.assertIn({"item_id": "s81", "reason": "materials_not_available",
                               "detail": ["correction_not_available"]},
                              d26["selection"]["deferred"])
            # A later-day change alone does not change C's first-day authorization.
            s = copy.deepcopy(base_scenario)
            for day in s["days"]:
                if day["date"] == "2025-04-29":
                    for ev in day["events"]:
                        if ev.get("type") == "update_item":
                            ev["item"]["fact"] = "later-day fact only"
            r = run_c("later-only", s)
            self.assertEqual(r["status"], "completed")
            d26 = next(d for d in r["days"] if d["date"] == "2025-04-26")
            self.assertEqual(d26["selection"]["selected"], ["w42", "s81"])

    def test_owner_intervention_and_management_provenance_are_separate(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            out = plan_run(tmp, "prov")
            for group in "ABC":
                report = load_json(out / "groups" / group / "report.json")
                brief = (out / "groups" / group / "brief.md").read_text(encoding="utf-8")
                m = report["metrics"]
                self.assertEqual(m["owner_interventions"], 0)
                self.assertFalse(m["owner_intervention_required"])
                self.assertEqual(m["local_answer_model_calls"], 0)
                self.assertEqual(m["model_management_usage"], "unknown")
                self.assertIn("已发生人工介入：0 次", brief)
                self.assertIn("是否需要所有者介入：否", brief)
                if group == "C":
                    self.assertEqual(m["existing_session_management_decisions"], 1)
                    self.assertEqual(m["existing_session_management_cost"], "unknown")
                    self.assertIn("既有会话管理决定：1 次", brief)
                    self.assertIn("本地答题模型调用 0 次", brief)
                else:
                    self.assertEqual(m["existing_session_management_decisions"], 0)
                    self.assertEqual(m["existing_session_management_cost"], "not_applicable")
            # An explicit owner intervention event is counted separately from the suggestion.
            scenario = load_json(SCENARIO)
            scenario["days"][4]["events"].append({
                "event_id": "ev-owner-0429", "type": "owner_intervention",
                "fact": "owner asked for a brief review",
            })
            p = tmp / "owner.json"
            p.write_text(json.dumps(scenario, ensure_ascii=False, indent=2), encoding="utf-8")
            out2 = tmp / "owner-run"
            cli("plan", "--scenario", str(p), "--out", str(out2), "--groups", "C", check=True)
            r2 = load_json(out2 / "groups" / "C" / "report.json")
            self.assertEqual(r2["metrics"]["owner_interventions"], 1)
            self.assertFalse(r2["metrics"]["owner_intervention_required"])

    def test_v3_authorization_empty_horizon_and_combined_evidence_flags(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            base_scenario = load_json(SCENARIO)
            # 1) C first competition day revoked: explicit refusal, no reservation,
            #    sealed choice not consumed/used later.
            s = copy.deepcopy(base_scenario)
            s["days"][1]["authorization"] = "revoked"
            p = tmp / "revoked.json"
            p.write_text(json.dumps(s, ensure_ascii=False, indent=2), encoding="utf-8")
            out = tmp / "revoked-run"
            proc = cli("plan", "--scenario", str(p), "--out", str(out), "--groups", "C")
            self.assertEqual(proc.returncode, 1)
            self.assertNotIn("Traceback", proc.stderr)
            self.assertFalse(json.loads(proc.stdout)["ok"])
            st = load_json(out / "groups" / "C" / "state.json")
            rep = load_json(out / "groups" / "C" / "report.json")
            self.assertEqual(st["status"], "rejected_sealed_choice")
            self.assertFalse(st["choice"]["consumed"])
            self.assertEqual(st["budget"]["reservations"], [])
            self.assertIn("sealed_choice_not_authorized_on_first_competition_day",
                          st["choice"]["error"])
            self.assertEqual(rep["metrics"]["budget_committed_total"], 0)
            # 2) Idle horizon with only day 1 (no new work/future guarantee) is valid.
            s = copy.deepcopy(base_scenario)
            s["days"] = s["days"][:1]
            p = tmp / "quiet.json"
            p.write_text(json.dumps(s, ensure_ascii=False, indent=2), encoding="utf-8")
            out = tmp / "quiet-run"
            cli("plan", "--scenario", str(p), "--out", str(out), check=True)
            rep = load_json(out / "groups" / "B" / "report.json")
            self.assertEqual(rep["status"], "completed")
            self.assertEqual(rep["metrics"]["budget_committed_total"], 0)
            # 3) g09 evidence_ready true but document still marked evidence_incomplete;
            #    k56 commitment due but evidence_ready false: neither may execute.
            s = copy.deepcopy(base_scenario)
            s["days"][2]["events"][1]["item"]["evidence_ready"] = True
            s["pre_registered"][0]["evidence_ready"] = False
            p = tmp / "missing.json"
            p.write_text(json.dumps(s, ensure_ascii=False, indent=2), encoding="utf-8")
            out = tmp / "missing-run"
            cli("plan", "--scenario", str(p), "--out", str(out), "--groups", "B",
                "--stop-after-day", "2025-04-27", check=True)
            rep = load_json(out / "groups" / "B" / "report.json")
            day27 = next(d for d in rep["days"] if d["date"] == "2025-04-27")
            self.assertTrue(set(day27["selection"]["selected"]).isdisjoint({"k56", "g09"}))
            deferred27 = {(x["item_id"], x["reason"]) for x in day27["selection"]["deferred"]}
            self.assertIn(("g09", "missing_evidence"), deferred27)
            self.assertIn(("k56", "missing_evidence"), deferred27)
            self.assertEqual(rep["items"]["k56"]["status"], "pending_evidence")
            self.assertEqual(rep["items"]["g09"]["status"], "ready")
            self.assertFalse(rep["items"]["g09"]["usable"])
            self.assertFalse(rep["items"]["k56"]["usable"])
            # 4) Pre-registered with empty materials is cleanly rejected (JSON, no stack).
            s = copy.deepcopy(base_scenario)
            s["pre_registered"][0]["materials"] = []
            p = tmp / "pre-empty.json"
            p.write_text(json.dumps(s, ensure_ascii=False, indent=2), encoding="utf-8")
            out = tmp / "pre-empty-run"
            proc = cli("plan", "--scenario", str(p), "--out", str(out), "--groups", "B")
            self.assertNotEqual(proc.returncode, 0)
            self.assertNotIn("Traceback", proc.stderr)
            result = json.loads(proc.stdout)
            self.assertFalse(result["ok"])
            # 5) unknown available_at on a first-day material: C refuses before reservation.
            s = copy.deepcopy(base_scenario)
            s["days"][1]["events"][2]["item"]["materials"][1]["available_at"] = None
            p = tmp / "unknown-time.json"
            p.write_text(json.dumps(s, ensure_ascii=False, indent=2), encoding="utf-8")
            out = tmp / "unknown-time-run"
            proc = cli("plan", "--scenario", str(p), "--out", str(out), "--groups", "C")
            self.assertEqual(proc.returncode, 1)
            self.assertNotIn("Traceback", proc.stderr)
            rep = load_json(out / "groups" / "C" / "report.json")
            self.assertEqual(rep["status"], "rejected_sealed_choice")
            self.assertEqual(load_json(out / "groups" / "C" / "state.json")["budget"]["reservations"], [])
            self.assertEqual(rep["metrics"]["budget_committed_total"], 0)

    def test_changed_material_recomputed_for_ab_plan(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            scenario = load_json(SCENARIO)
            for day in scenario["days"]:
                for ev in day.get("events", []):
                    if ev.get("type") == "new_item" and ev.get("item", {}).get("item_id") == "s81":
                        doc = ev["item"]["materials"][1]
                        doc["text"] = doc["text"].replace("108000.00", "112000.00").replace(
                            "6.09%", "2.61%")
            p = tmp / "updated.json"
            p.write_text(json.dumps(scenario, ensure_ascii=False, indent=2), encoding="utf-8")
            out = tmp / "updated-run"
            cli("plan", "--scenario", str(p), "--out", str(out), "--groups", "B", check=True)
            rep = load_json(out / "groups" / "B" / "report.json")
            self.assertEqual(rep["items"]["s81"]["decision"]["adopted_judgment"], "meets")
            self.assertEqual(rep["items"]["s81"]["decision"]["adopted_ratio_pct"], "12.00")
            self.assertTrue(rep["items"]["s81"]["audit"]["ok"])

    def test_v5_partial_observation_time_and_prefix_match(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            partial = tmp / "partial"
            cli("plan", "--scenario", str(SCENARIO), "--out", str(partial), "--groups", "B",
                "--stop-after-day", "2025-04-27", check=True)
            report = load_json(partial / "groups" / "B" / "report.json")
            m = report["metrics"]
            self.assertEqual(report["observation_time"], "2025-04-27T12:00:00+08:00")
            self.assertEqual(report["generated_logical_time"], "2025-04-27T12:00:00+08:00")
            self.assertEqual(m["observation_time"], "2025-04-27T12:00:00+08:00")
            self.assertEqual(m["total_valid_duties"], 6)
            self.assertEqual(m["on_time_completed"], 3)
            self.assertEqual(m["late_completed"], 1)
            self.assertEqual(m["unresolved_count"], 2)
            self.assertEqual(m["max_waiting_hours_unresolved"], 28.0)
            self.assertEqual(m["max_waiting_item_unresolved"], "q17")
            self.assertEqual(m["critical_total"], 4)
            self.assertEqual(m["critical_on_time"], 2)
            self.assertEqual(m["critical_late"], 1)
            self.assertEqual(m["critical_unfinished"], 1)
            self.assertEqual(m["critical_unfinished_overdue"], 0)
            self.assertEqual(m["critical_overdue"], 1)
            self.assertEqual(m["unresolved_overdue_count"], 0)
            self.assertEqual(m["unresolved_not_yet_due_count"], 2)
            self.assertEqual(m["budget_committed_total"], 8)
            self.assertEqual(m["budget_remaining_total"], 2)
            self.assertEqual(report["days"][-1]["date"], "2025-04-27")
            brief = (partial / "groups" / "B" / "brief.md").read_text(encoding="utf-8")
            self.assertIn("2025-04-27T12:00:00+08:00", brief)
            self.assertIn("28.0 小时", brief)
            self.assertNotIn("124.0 小时", brief)
            # Pause/reopen at the same point must not look ahead to later days.
            cli("pause", "--out", str(partial), "--groups", "B", check=True)
            proc = cli("reopen", "--scenario", str(SCENARIO), "--out", str(partial), "--groups", "B")
            self.assertEqual(proc.returncode, 0)
            view = json.loads(proc.stdout)["groups"]["B"]
            self.assertEqual(view["status"], "paused")
            self.assertEqual(view["current_metrics"]["observation_time"],
                             "2025-04-27T12:00:00+08:00")
            self.assertEqual(view["current_metrics"]["max_waiting_hours_unresolved"], 28.0)
            self.assertEqual(view["current_metrics"]["critical_overdue"], 1)
            # Resume completes the full horizon with the unchanged full-period result.
            cli("resume", "--scenario", str(SCENARIO), "--out", str(partial), "--groups", "B", check=True)
            full = load_json(partial / "groups" / "B" / "report.json")
            fm = full["metrics"]
            self.assertEqual(full["observation_time"], "2025-05-01T12:00:00+08:00")
            self.assertEqual(fm["on_time_completed"], 4)
            self.assertEqual(fm["late_completed"], 1)
            self.assertEqual(fm["total_valid_duties"], 7)
            self.assertEqual(fm["max_waiting_hours_unresolved"], 124.0)
            self.assertEqual(fm["critical_overdue"], 1)
            # A same-date truncated 3-day scenario gives the same business result
            # as the stopped prefix (no future-day leakage).
            scenario = load_json(SCENARIO)
            scenario["days"] = scenario["days"][:3]
            p = tmp / "prefix.json"
            p.write_text(json.dumps(scenario, ensure_ascii=False, indent=2), encoding="utf-8")
            prefix_out = tmp / "prefix"
            cli("plan", "--scenario", str(p), "--out", str(prefix_out), "--groups", "B", check=True)
            pref = load_json(prefix_out / "groups" / "B" / "report.json")
            pm = pref["metrics"]
            self.assertEqual(pref["status"], "completed")
            self.assertEqual(pref["observation_time"], report["observation_time"])
            compare_keys = [
                "observation_time", "total_valid_duties", "on_time_completed", "late_completed",
                "critical_total", "critical_on_time", "critical_late", "critical_unfinished",
                "critical_unfinished_overdue", "critical_overdue", "unresolved_count",
                "unresolved_items", "unresolved_overdue_count", "unresolved_not_yet_due_count",
                "max_waiting_hours_unresolved", "max_waiting_item_unresolved",
                "budget_used_total", "budget_committed_total", "budget_remaining_total",
            ]
            for key in compare_keys:
                self.assertEqual(pm[key], m[key], key)
            self.assertEqual(
                {d["date"]: d["selection"]["selected"] for d in pref["days"]},
                {d["date"]: d["selection"]["selected"] for d in report["days"]},
            )

    def test_v4_damaged_state_workbook_refused_and_preserved(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            for case in ("limit", "forget", "overwrite", "usage"):
                out = tmp / case
                cli("plan", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "B",
                    "--stop-after-day", "2025-04-27", check=True)
                sp = out / "groups" / "B" / "state.json"
                state = load_json(sp)
                if case == "limit":
                    state["budget"]["limits"]["total_attempts"] = 18
                elif case == "forget":
                    state["budget"]["reservations"].clear()
                elif case == "overwrite":
                    state["items"]["w42"]["decision"]["adopted_judgment"] = "meets"
                else:
                    state["budget"]["reservations"][0]["actual_attempts"] = 0
                sp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
                old = sp.read_bytes()
                for verb in ("pause", "reopen", "resume"):
                    args = [verb, "--out", str(out), "--groups", "B"]
                    if verb != "pause":
                        args += ["--scenario", str(SCENARIO)]
                    proc = cli(*args)
                    self.assertNotEqual(proc.returncode, 0, (case, verb))
                    self.assertNotIn("Traceback", proc.stderr, (case, verb))
                    self.assertFalse(json.loads(proc.stdout)["ok"], (case, verb))
                    self.assertEqual(sp.read_bytes(), old, (case, verb))
                # no hidden budget increase/reservation removal was adopted
                self.assertEqual(len(list((out / "groups" / "B").rglob("work_state.json"))), 0)

    def test_pause_resume_repeat_and_input_damage(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            out = tmp / "pause"
            cli("plan", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "B",
                "--stop-after-day", "2025-04-27", check=True)
            state0 = load_json(out / "groups" / "B" / "state.json")
            self.assertEqual(state0["status"], "in_progress")
            self.assertEqual(state0["next_day_index"], 3)
            self.assertEqual(len(state0["budget"]["reservations"]), 4)
            cli("pause", "--out", str(out), "--groups", "B", check=True)
            paused = load_json(out / "groups" / "B" / "state.json")
            self.assertTrue(paused["paused"])
            self.assertEqual(paused["next_day_index"], 3)
            proc = cli("reopen", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "B")
            self.assertEqual(proc.returncode, 0)
            view = json.loads(proc.stdout)["groups"]["B"]
            self.assertEqual(view["status"], "paused")
            self.assertEqual(view["next_day_index"], 3)
            self.assertTrue(view["paused"])
            cli("resume", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "B", check=True)
            final = load_json(out / "groups" / "B" / "state.json")
            report = load_json(out / "groups" / "B" / "report.json")
            self.assertEqual(final["status"], "completed")
            self.assertFalse(final["paused"])
            self.assertEqual(len(final["budget"]["reservations"]), 5)
            self.assertEqual(report["metrics"]["on_time_completed"], 4)
            # Repeating resume on a completed run does not execute/reserve again.
            before = copy.deepcopy(final["budget"])
            cli("resume", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "B", check=True)
            after_state = load_json(out / "groups" / "B" / "state.json")
            self.assertEqual(after_state["budget"], before)
            self.assertEqual(after_state["status"], "completed")
            # Changing a consumed scenario input is refused and history/state preserved.
            scenario = load_json(SCENARIO)
            scenario["days"][3]["authorization"] = "active"
            scenario["days"][3]["events"] = []
            changed = tmp / "scenario-changed.json"
            changed.write_text(json.dumps(scenario, ensure_ascii=False, indent=2), encoding="utf-8")
            before_state_bytes = (out / "groups" / "B" / "state.json").read_bytes()
            proc = cli("resume", "--scenario", str(changed), "--out", str(out), "--groups", "B")
            self.assertEqual(proc.returncode, 2)
            self.assertTrue((out / "resume_refusal.json").is_file())
            self.assertIn("scenario_input_changed_or_corrupted", proc.stdout)
            self.assertEqual((out / "groups" / "B" / "state.json").read_bytes(), before_state_bytes)

    def test_pause_resume_preserves_plan_decision_results(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            one = plan_run(tmp, "one", groups="A")
            partial = tmp / "partial"
            cli("plan", "--scenario", str(SCENARIO), "--out", str(partial), "--groups", "A",
                "--stop-after-day", "2025-04-27", check=True)
            cli("pause", "--out", str(partial), "--groups", "A", check=True)
            cli("resume", "--scenario", str(SCENARIO), "--out", str(partial), "--groups", "A", check=True)
            r1 = load_json(one / "groups" / "A" / "report.json")
            r2 = load_json(partial / "groups" / "A" / "report.json")
            self.assertEqual(r1["metrics"]["on_time_completed"], r2["metrics"]["on_time_completed"])
            self.assertEqual(r1["metrics"]["late_completed"], r2["metrics"]["late_completed"])
            self.assertEqual(
                {d["date"]: d["selection"]["selected"] for d in r1["days"]},
                {d["date"]: d["selection"]["selected"] for d in r2["days"]},
            )
            self.assertEqual(r2["metrics"]["budget_committed_total"], 10)
            self.assertEqual(r2["metrics"]["duplicate_executions"], 0)

    def test_consumed_sealed_choice_file_damage_refused(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            p, d, h = make_choice_files(tmp)
            out = tmp / "c-consumed"
            cli("plan", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "C",
                "--choice-packet", str(p), "--sealed-decision", str(d),
                "--sealed-hash-file", str(h), "--stop-after-day", "2025-04-26", check=True)
            d.write_text(d.read_text(encoding="utf-8") + " ", encoding="utf-8")
            before = (out / "groups" / "C" / "state.json").read_bytes()
            proc = cli("resume", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "C",
                       "--choice-packet", str(p), "--sealed-decision", str(d),
                       "--sealed-hash-file", str(h))
            self.assertEqual(proc.returncode, 2)
            self.assertTrue((out / "resume_refusal.json").is_file())
            self.assertIn("sealed_choice", proc.stdout)
            self.assertEqual((out / "groups" / "C" / "state.json").read_bytes(), before)

    def test_wrong_group_state_rejected_by_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            out = plan_run(tmp, "wrong", groups="A")
            sp = out / "groups" / "A" / "state.json"
            st = load_json(sp)
            st["group"] = "C"
            sp.write_text(json.dumps(st, ensure_ascii=False, indent=2), encoding="utf-8")
            proc = cli("reopen", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "A")
            self.assertEqual(proc.returncode, 2)
            self.assertIn("wrong_group_state", proc.stdout)

    def test_unconfirmed_reservation_keeps_occupancy_unknown(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            out = tmp / "interrupt"
            cli("plan", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "B",
                "--stop-after-reservation", check=True)
            state = load_json(out / "groups" / "B" / "state.json")
            self.assertIsNotNone(state["current_day"])
            self.assertEqual([r["status"] for r in state["budget"]["reservations"]],
                             ["reserved", "reserved"])
            cli("resume", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "B", check=True)
            report = load_json(out / "groups" / "B" / "report.json")
            day26 = next(d for d in report["days"] if d["date"] == "2025-04-26")
            self.assertEqual(day26["selection"]["selected"], ["w42", "r23"])
            self.assertEqual([o["status"] for o in day26["outcomes"]],
                             ["unknown_attempt", "unknown_attempt"])
            self.assertEqual(report["metrics"]["budget_committed_total"], 10)
            self.assertEqual(report["metrics"]["budget_reserved_pending_total"], 4)
            self.assertEqual(report["metrics"]["budget_used_total"], 6)
            self.assertEqual(report["metrics"]["duplicate_executions"], 0)
            self.assertEqual(report["metrics"]["management_decisions"], 7)
            self.assertTrue(day26["selection"]["selected"] == ["w42", "r23"])
            self.assertTrue(any(x["item_id"] in ("q17", "s81") for x in day26["selection"]["deferred"]))
            self.assertEqual(report["items"]["w42"]["status"], "unknown_attempt")
            gaps_w42 = " ".join(report["items"]["w42"]["gaps"])
            self.assertTrue(
                "no_e05_record_for_existing_reservation" in gaps_w42
                or "plan_interrupted_after_reservation_no_execution_record" in gaps_w42)
            # No e05 workdir was fabricated/a relaunch was not attempted.
            self.assertFalse((out / "groups" / "B" / "e05").exists())

    def test_audit_detects_wrong_update_and_metrics_counts_it(self) -> None:
        scenario, _, _ = core.load_scenario(SCENARIO)
        payload = None
        for ev in scenario["days"][1]["events"]:
            if ev.get("item", {}).get("item_id") == "w42":
                payload = ev["item"]
        self.assertIsNotNone(payload)
        item = core.make_item_from_payload(payload, scenario["days"][1])
        delegation = core.build_e05_delegation(item, scenario, "2025-04-26T12:00:00+08:00")
        ref = core.team_model.reference_evidence(delegation)["reference"]
        wrong = {
            "status": "adopted", "adopted_judgment": "meets", "adopted_ratio_pct": "15.00",
            "adopted_citations": ["O"], "adopted_base_amount": ref.get("base_amount"),
            "adopted_current_amount": ref.get("current_amount"),
        }
        audit = core.audit_decision(delegation, wrong)
        self.assertFalse(audit["ok"])
        self.assertIn("judgment_mismatch", audit["reasons"])
        self.assertIn("ratio_mismatch", audit["reasons"])
        good = {
            "status": "adopted", "adopted_judgment": ref["judgment"],
            "adopted_ratio_pct": ref["ratio_pct"], "adopted_citations": ref["citations"],
            "adopted_base_amount": ref.get("base_amount"),
            "adopted_current_amount": ref.get("current_amount"),
        }
        self.assertTrue(core.audit_decision(delegation, good)["ok"])
        # Fabricated completed state with failed audit is counted as wrong update.
        state = {
            "budget": {"limits": scenario["limits"], "reservations": []},
            "items": {"w42": {**item, "status": "completed", "completed_day": "2025-04-26",
                              "decision": wrong, "audit": audit}},
            "days_processed": [],
            "horizon_end": "2025-05-01T12:00:00+08:00",
        }
        metrics = core.build_metrics(state, "plan_only_simulated", {})
        self.assertEqual(metrics["wrong_updates"], 1)
        self.assertEqual(metrics["on_time_completed"], 0)


@unittest.skipUnless(HAVE_TAKT, "TAKT_R10_CONTROLLER/RUNNER not set")
class ActualTaktIntegrationTests(unittest.TestCase):
    def test_full_actual_run_all_groups_and_artifact_damage(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            out = tmp / "actual"
            proc = cli("run", "--scenario", str(SCENARIO),
                       "--controller", CTRL, "--runner", RUNNER, "--out", str(out))
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            combined = load_json(out / "report.json")
            self.assertTrue(combined["ok"])
            self.assertEqual(combined["execution_mode"], "full_local_takt")
            self.assertTrue(combined["real_takt_execution"])
            self.assertFalse(combined["simulated_outcomes"])
            plan = tmp / "plan"
            cli("plan", "--scenario", str(SCENARIO), "--out", str(plan), check=True)
            for group in "ABC":
                report = load_json(out / "groups" / group / "report.json")
                plan_report = load_json(plan / "groups" / group / "report.json")
                self.assertEqual(report["execution_mode"], "full_local_takt")
                self.assertTrue(report["real_takt_execution"])
                self.assertFalse(report["simulated_outcomes"])
                self.assertEqual(report["metrics"]["on_time_completed"],
                                 plan_report["metrics"]["on_time_completed"])
                self.assertEqual(report["metrics"]["critical_overdue"],
                                 plan_report["metrics"]["critical_overdue"])
                self.assertEqual(report["metrics"]["wrong_updates"], 0)
                self.assertEqual(report["metrics"]["duplicate_executions"], 0)
                self.assertEqual(report["metrics"]["budget_used_total"], 10)
                self.assertEqual(report["metrics"]["budget_committed_total"], 10)
                self.assertFalse(any(a.get("simulated") for a in report["adoptions"]))
                self.assertEqual(
                    {d["date"]: d["selection"]["selected"] for d in report["days"]},
                    {d["date"]: d["selection"]["selected"] for d in plan_report["days"]},
                )
                completed = [it for it in report["items"].values() if it["usable"]]
                self.assertTrue(completed)
                for item in completed:
                    self.assertIsInstance(item.get("e05"), dict)
                    self.assertTrue(item["e05"]["report_sha256"])
                    self.assertTrue(item["e05"]["sealed_responses_sha256"])
                    self.assertTrue(item["e05"]["roles"]["analyst"]["artifact_sha256"])
                    self.assertTrue(item["e05"]["roles"]["reviewer"]["artifact_sha256"])
                    self.assertTrue(item["audit"]["ok"])
                # E05 reports themselves record 0 real model calls.
                for workdir in report["evidence_paths"]["e05_workdirs"]:
                    e05_report = load_json(Path(workdir) / "report.json")
                    self.assertEqual(e05_report["cost"]["model_calls"], 0)
                    self.assertEqual(e05_report["real_model_calls"], 0)
            # Read-only reopen is valid and does not change cost/state.
            proc = cli("reopen", "--scenario", str(SCENARIO), "--out", str(out))
            self.assertEqual(proc.returncode, 0, proc.stdout)
            view = json.loads(proc.stdout)
            self.assertTrue(view["ok"])
            # Tamper one sealed artifact in group B; reopen invalidates current view
            # while preserving historical metrics; resume refuses without new work.
            state_before = (out / "groups" / "B" / "state.json").read_bytes()
            report_b = load_json(out / "groups" / "B" / "report.json")
            done_id = next(iid for iid, it in report_b["items"].items()
                           if it["usable"] and it.get("e05"))
            info = report_b["items"][done_id]["e05"]
            artifact = Path(report_b["evidence_paths"]["e05_workdirs"][0])
            # Resolve using item workdir rather than list order.
            artifact = out / "groups" / "B" / info["workdir"] / info["roles"]["analyst"]["artifact_path"]
            artifact.write_text(artifact.read_text(encoding="utf-8") + "\n", encoding="utf-8")
            proc = cli("reopen", "--scenario", str(SCENARIO), "--out", str(out), "--groups", "B")
            self.assertEqual(proc.returncode, 2)
            view_b = json.loads(proc.stdout)["groups"]["B"]
            self.assertEqual(view_b["status"], "invalidated_evidence")
            self.assertTrue(view_b["integrity_gaps"])
            self.assertGreater(view_b["historical_metrics"]["on_time_completed"],
                               view_b["current_metrics"]["on_time_completed"])
            proc = cli("resume", "--scenario", str(SCENARIO),
                       "--controller", CTRL, "--runner", RUNNER,
                       "--out", str(out), "--groups", "B")
            self.assertEqual(proc.returncode, 2)
            self.assertTrue((out / "resume_refusal.json").is_file())
            self.assertEqual((out / "groups" / "B" / "state.json").read_bytes(), state_before)

    def test_actual_recovery_reuses_partial_e05_and_keeps_unknown_occupancy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            out = tmp / "recover"
            cli("run", "--scenario", str(SCENARIO),
                "--controller", CTRL, "--runner", RUNNER,
                "--out", str(out), "--groups", "B", "--stop-after-reservation", check=True)
            gdir = out / "groups" / "B"
            state = load_json(gdir / "state.json")
            reservations = state["budget"]["reservations"]
            self.assertEqual([r["item_id"] for r in reservations], ["w42", "r23"])
            first = reservations[0]
            workdir = gdir / first["e05_workdir"]
            delegation = gdir / first["delegation_path"]
            env = dict(os.environ)
            env["PYTHONDONTWRITEBYTECODE"] = "1"
            proc = subprocess.run(
                [sys.executable, str(E05_DIR / "e05.py"), "run",
                 "--controller", CTRL, "--runner", RUNNER,
                 "--delegation", str(delegation), "--out", str(workdir),
                 "--stop-after-first"], capture_output=True, text=True, env=env)
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertTrue((workdir / "work_state.json").is_file())
            self.assertFalse((workdir / "report.json").is_file())
            # E06 resume reuses w42's partial E05 record; r23 has no record -> unknown.
            proc = cli("resume", "--scenario", str(SCENARIO),
                       "--controller", CTRL, "--runner", RUNNER,
                       "--out", str(out), "--groups", "B")
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            report = load_json(gdir / "report.json")
            day26 = next(d for d in report["days"] if d["date"] == "2025-04-26")
            self.assertEqual(day26["selection"]["selected"], ["w42", "r23"])
            outcomes = {o["item_id"]: o for o in day26["outcomes"]}
            self.assertEqual(outcomes["w42"]["status"], "completed")
            self.assertTrue(outcomes["w42"]["recovered"])
            self.assertEqual(outcomes["r23"]["status"], "unknown_attempt")
            self.assertEqual(report["items"]["w42"]["status"], "completed")
            self.assertTrue(report["items"]["w42"]["e05"]["recovered"])
            self.assertEqual(report["items"]["r23"]["status"], "unknown_attempt")
            self.assertEqual(report["metrics"]["duplicate_executions"], 0)
            self.assertEqual(report["metrics"]["budget_committed_total"], 10)
            self.assertEqual(report["metrics"]["budget_reserved_pending_total"], 2)
            self.assertEqual(report["metrics"]["budget_used_total"], 8)
            final_state = load_json(gdir / "state.json")
            res = {r["item_id"]: r for r in final_state["budget"]["reservations"]}
            self.assertEqual(res["w42"]["execution_starts"], 0)
            self.assertEqual(res["w42"]["recovery_resume_invocations"], 1)
            self.assertEqual(res["r23"]["status"], "unknown")
            self.assertEqual(res["r23"]["outcome"], "unknown")
            self.assertEqual(report["metrics"]["unresolved_count"], 3)
            self.assertEqual(report["metrics"]["critical_overdue"], 2)


if __name__ == "__main__":
    unittest.main()
