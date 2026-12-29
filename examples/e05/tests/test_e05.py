import copy
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from pathlib import Path

E05_DIR = Path(__file__).resolve().parents[1]
E05 = E05_DIR / "e05.py"
INGEST = E05_DIR / "ingest.py"
DELEGATION = E05_DIR / "delegation.json"
sys.path.insert(0, str(E05_DIR))
import team_model  # noqa: E402

CONTROLLER = os.environ.get("TAKT_R9_CONTROLLER", "")
RUNNER = os.environ.get("TAKT_R9_RUNNER", "")


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run_e05(*args, timeout=90):
    proc = subprocess.run(
        [sys.executable, str(E05), *map(str, args)],
        capture_output=True, text=True, timeout=timeout,
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
    return proc.returncode, proc.stdout, proc.stderr


def run_cli_json(*args, timeout=90):
    rc, out, err = run_e05(*args, timeout=timeout)
    lines = [line for line in out.splitlines() if line.strip()]
    data = json.loads(lines[-1]) if lines else {"ok": False, "stdout": out, "stderr": err}
    return rc, data, out, err


def expected_judgment_ratio(delegation):
    docs = team_model.visible_documents(delegation)
    base = None
    current = None
    for doc in docs:
        text = doc["text"]
        if doc["kind"] == "correction":
            m = re.search(r"2024年度合并营业总收入为([0-9.]+)", text)
            if m:
                current = Fraction(Decimal(m.group(1)))
        elif base is None:
            m = re.search(r"2023年同期合并营业总收入([0-9.]+)", text)
            if m:
                base = Fraction(Decimal(m.group(1)))
            m2 = re.search(r"2024年度合并营业总收入([0-9.]+)", text)
            if m2:
                current = Fraction(Decimal(m2.group(1)))
    ratio = (current - base) / base * Fraction(100)
    scaled = ratio * 100
    q, r = divmod(scaled.numerator, scaled.denominator)
    if r * 2 >= scaled.denominator:
        q += 1
    display = f"{q // 100}.{q % 100:02d}"
    threshold = Fraction(Decimal(str(delegation["threshold_pct"])))
    judgment = "meets" if ratio >= threshold else "below"
    return judgment, display


class TeamModelTests(unittest.TestCase):
    def test_two_methods_agree_and_amount_change_flips_decision(self):
        delegation = json.loads(DELEGATION.read_text())
        for role in ("analyst", "reviewer"):
            packet = team_model.packet_for_role(delegation, role, "T-" + role)
            answer = team_model.answer_for_packet(packet)
            self.assertEqual(expected_judgment_ratio(delegation),
                             (answer["judgment"], answer["ratio_pct"]))
            self.assertEqual(["O", "C"], answer["citations"])
            self.assertEqual([], answer["missing_evidence"])
        below = copy.deepcopy(delegation)
        below["documents"][1]["text"] = re.sub(
            r"145741\.63", "100000.00", below["documents"][1]["text"])
        meets = copy.deepcopy(delegation)
        meets["documents"][1]["text"] = re.sub(
            r"145741\.63", "200000.00", meets["documents"][1]["text"])
        for role in ("analyst", "reviewer"):
            a = team_model.answer_for_packet(team_model.packet_for_role(below, role, "X"))
            b = team_model.answer_for_packet(team_model.packet_for_role(meets, role, "X"))
            self.assertEqual("below", a["judgment"])
            self.assertEqual("meets", b["judgment"])
            self.assertNotEqual(a["ratio_pct"], b["ratio_pct"])

    def test_evidence_validation_catches_missing_citation_ratio_and_judgment(self):
        delegation = json.loads(DELEGATION.read_text())
        bundle = team_model.reference_evidence(delegation)
        reference = bundle["reference"]
        packet = team_model.packet_for_role(delegation, "analyst", "A-test")
        valid = team_model.answer_for_packet(packet)
        self.assertEqual([], team_model.validate_answer_against_reference(valid, packet, reference))
        missing_citation = copy.deepcopy(valid)
        missing_citation["current_citation"] = None
        missing_citation["citations"] = [valid["base_citation"]]
        reasons = team_model.validate_answer_against_reference(missing_citation, packet, reference)
        self.assertIn("current_citation_mismatch", reasons)
        self.assertIn("citation_set_mismatch", reasons)
        relative_change = copy.deepcopy(valid)
        relative_change["ratio_pct"] = "5.50"
        reasons = team_model.validate_answer_against_reference(relative_change, packet, reference)
        self.assertIn("ratio_mismatch", reasons)
        wrong_judgment = copy.deepcopy(valid)
        wrong_judgment["judgment"] = "meets" if valid["judgment"] == "below" else "below"
        reasons = team_model.validate_answer_against_reference(wrong_judgment, packet, reference)
        self.assertIn("judgment_mismatch", reasons)

    def test_unrecognized_or_missing_material_returns_specific_gap(self):
        delegation = json.loads(DELEGATION.read_text())
        broken = copy.deepcopy(delegation)
        broken["documents"][1]["text"] = (
            "更正2024年度合并营业总收入为暂不能确认，较原快报下调5.50%。"
            "营业利润同比增加20.40%。更正快报未经审计，后续以年报为准。")
        for role in ("analyst", "reviewer"):
            answer = team_model.answer_for_packet(
                team_model.packet_for_role(broken, role, "X"))
            self.assertEqual("insufficient", answer["judgment"])
            self.assertIn("missing_current", answer["missing_evidence"])
            self.assertIsNone(answer["ratio_pct"])
        no_threshold = copy.deepcopy(delegation)
        no_threshold.pop("threshold_pct")
        answer = team_model.answer_for_packet(
            team_model.packet_for_role(no_threshold, "analyst", "X"))
        self.assertEqual("insufficient", answer["judgment"])
        self.assertIn("missing_threshold", answer["missing_evidence"])


@unittest.skipUnless(CONTROLLER and RUNNER and Path(CONTROLLER).is_file()
                     and Path(RUNNER).is_file(),
                     "built takt_controller/takt_runner_app paths not provided")
class TeamIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="e05-test-"))
        self.delegation = json.loads(DELEGATION.read_text())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def write_delegation(self, name, delegation):
        path = self.tmp / f"{name}.json"
        path.write_text(json.dumps(delegation, ensure_ascii=False, indent=2) + "\n")
        return path

    def run_event(self, name="run", delegation_path=None, extra=None):
        out = self.tmp / name
        args = ["run", "--controller", CONTROLLER, "--runner", RUNNER,
                "--delegation", delegation_path or DELEGATION, "--out", out]
        if extra:
            args.extend(extra)
        rc, data, stdout, stderr = run_cli_json(*args)
        return rc, data, out, stdout, stderr

    def resume_event(self, out, delegation_path=None):
        args = ["resume", "--controller", CONTROLLER, "--runner", RUNNER,
                "--out", out]
        if delegation_path:
            args.extend(["--delegation", delegation_path])
        rc, data, stdout, stderr = run_cli_json(*args)
        return rc, data, out, stdout, stderr

    def test_normal_event_uses_real_takt_artifacts_and_reopen_is_read_only(self):
        rc, data, out, stdout, stderr = self.run_event("normal")
        self.assertEqual(0, rc, stderr + stdout)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("adopted", report["status"])
        decision = report["decision"]
        expected = expected_judgment_ratio(self.delegation)
        self.assertEqual(expected[0], decision["adopted_judgment"])
        self.assertEqual(expected[1], decision["adopted_ratio_pct"])
        self.assertEqual(2, report["cost"]["local_execution_attempts"])
        self.assertIsNone(report["cost"]["model_tokens"])
        self.assertEqual(0, report["real_model_calls"])
        roles = report["roles"]
        self.assertEqual("sealed", roles["analyst"]["status"])
        self.assertEqual("sealed", roles["reviewer"]["status"])
        self.assertNotEqual(roles["analyst"]["attempt_id"], roles["reviewer"]["attempt_id"])
        self.assertNotEqual(roles["analyst"]["output"]["calculation_method"],
                            roles["reviewer"]["output"]["calculation_method"])
        self.assertEqual(["O", "C"], decision["adopted_citations"])
        self.assertEqual("superseded", decision["prior_status"])
        self.assertEqual({"revision": 1, "judgment": "meets", "source": "O"},
                         decision["prior"])
        self.assertEqual("below", decision["tracking_marker"]["current"])
        brief = (out / "brief.md").read_text()
        for snippet in (report["work_id"], decision["adopted_judgment"],
                        decision["adopted_ratio_pct"], "不构成投资建议",
                        "本地 Takt 执行尝试 2/2", "是否需要所有者介入：否"):
            self.assertIn(snippet, brief)
        # Ingest the sealed actual outputs offline and replay both roles.
        ingest_out = self.tmp / "ingest_normal"
        proc = subprocess.run(
            [sys.executable, str(INGEST), "verify", "--delegation",
             str(out / "sealed" / "delegation.json"), "--sealed",
             str(out / "sealed_responses.json"), "--out", str(ingest_out)],
            capture_output=True, text=True, timeout=30,
            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
        self.assertEqual(0, proc.returncode, proc.stderr + proc.stdout)
        ing = json.loads((ingest_out / "ingestion_report.json").read_text())
        self.assertTrue(ing["ok"], ing["gaps"])
        self.assertEqual("matched", ing["roles"]["analyst"][0]["replay_status"])
        self.assertEqual("matched", ing["roles"]["reviewer"][0]["replay_status"])
        # Reopen duplicate notification is read-only and does not add attempts.
        before_hashes = {p.name: sha(p) for p in [out / "work_state.json", out / "report.json",
                                                  out / "sealed" / "analyst.artifact.json"]}
        rc1, r1, _, _ = run_cli_json("reopen", "--out", out)
        rc2, r2, _, _ = run_cli_json("reopen", "--out", out)
        self.assertEqual(0, rc1)
        self.assertEqual(0, rc2)
        self.assertEqual("adopted", r1["decision_status"])
        self.assertEqual(2, r1["attempts_used"])
        self.assertEqual([], r1["integrity_gaps"])
        self.assertEqual(r1, r2)
        after_hashes = {p.name: sha(p) for p in [out / "work_state.json", out / "report.json",
                                                 out / "sealed" / "analyst.artifact.json"]}
        self.assertEqual(before_hashes, after_hashes)

    def test_early_stops_for_availability_budget_roles_and_revocation(self):
        # Correction not yet acquired: prior retained, no attempts.
        not_yet = copy.deepcopy(self.delegation)
        not_yet["as_of"] = "2025-04-26T10:00:00+08:00"
        rc, data, out, stdout, stderr = self.run_event(
            "not_yet", self.write_delegation("not_yet", not_yet))
        self.assertEqual(0, rc, stderr + stdout)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("prior_retained", report["status"])
        self.assertEqual("retained", report["decision"]["prior_status"])
        self.assertEqual(0, report["cost"]["local_execution_attempts"])
        self.assertIn("correction_not_available", report["gaps"])
        self.assertEqual("meets", report["decision"]["prior"]["judgment"])
        self.assertFalse((out / "takt").exists())

        budget = copy.deepcopy(self.delegation)
        budget["budget"]["max_attempts"] = 1
        rc, data, out, _, _ = self.run_event(
            "budget", self.write_delegation("budget", budget))
        self.assertEqual(0, rc)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("blocked", report["status"])
        self.assertIn("insufficient_budget", report["gaps"])
        self.assertTrue(report["decision"]["owner_intervention_required"])
        self.assertEqual(0, report["cost"]["local_execution_attempts"])

        conflict = copy.deepcopy(self.delegation)
        conflict["appointments"]["reviewer"] = conflict["appointments"]["analyst"]
        rc, data, out, _, _ = self.run_event(
            "conflict", self.write_delegation("conflict", conflict))
        report = json.loads((out / "report.json").read_text())
        self.assertIn("role_conflict", report["gaps"])
        self.assertEqual(0, report["cost"]["local_execution_attempts"])

        revoked = copy.deepcopy(self.delegation)
        revoked["revocations"] = [{"member_id": "V01", "reason": "test-revocation"}]
        rc, data, out, _, _ = self.run_event(
            "revoked", self.write_delegation("revoked", revoked))
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("blocked", report["status"])
        self.assertTrue(any(g.startswith("role_revoked:") for g in report["gaps"]))

    def _write_worker(self, name, body):
        path = self.tmp / name
        path.write_text("#!/usr/bin/env python3\n" + body)
        path.chmod(0o700)
        return path

    def _custom_worker_prefix(self):
        return (
            "import json, sys, urllib.parse\n"
            "from pathlib import Path\n"
            "sys.dont_write_bytecode = True\n"
            f"sys.path.insert(0, {str(E05_DIR)!r})\n"
            "import team_model\n"
            "job = json.loads(sys.stdin.read())\n"
            "ref = job.get('prompt_ref', '')\n"
            "parsed = urllib.parse.urlparse(ref)\n"
            "path = Path(urllib.parse.unquote(parsed.path)) if parsed.scheme == 'file' else Path(ref)\n"
            "packet = json.loads(path.read_text())\n")

    def test_s1_invalid_material_facts_blocked_before_dispatch(self):
        variants = []

        def add(name, mutate, expected_gap):
            item = copy.deepcopy(self.delegation)
            mutate(item)
            variants.append((name, item, expected_gap))

        add("replaces", lambda d: d["documents"][1].__setitem__("replaces", "not-O"),
            "invalid_correction_target:C:not-O")
        add("empty_avail", lambda d: d["documents"][1].__setitem__("available_at", ""),
            "invalid_available_at:C:missing")
        add("published_future", lambda d: d["documents"][1].__setitem__("published_on", "2025-05-01"),
            "published_after_as_of:C")
        add("naive_time", lambda d: d["documents"][1].__setitem__("available_at", "2025-04-26T11:00:00"),
            "invalid_available_at:C:missing_timezone")
        add("unit_mismatch", lambda d: d["documents"][1].__setitem__(
            "text", d["documents"][1]["text"].replace("万元", "元", 1)), "unit_mismatch:C:元")
        add("negative", lambda d: d["documents"][1].__setitem__(
            "text", d["documents"][1]["text"].replace("145741.63", "-145741.63")), "negative_amount:C")
        add("duplicate_id", lambda d: d["documents"][1].__setitem__("id", "O"), "duplicate_document_id:O")
        for name, delegation, expected_gap in variants:
            with self.subTest(name=name):
                path = self.write_delegation("s1_" + name, delegation)
                rc, data, out, stdout, stderr = self.run_event("s1_" + name, path)
                self.assertEqual(0, rc, stderr + stdout)
                report = json.loads((out / "report.json").read_text())
                self.assertEqual("blocked", report["status"])
                self.assertEqual(0, report["cost"]["local_execution_attempts"])
                self.assertTrue(any(expected_gap in g for g in report["gaps"]),
                                (expected_gap, report["gaps"]))
                self.assertFalse((out / "takt").exists())

    def test_s1_supplement_amount_context_provenance_and_visibility(self):
        blocked_cases = []

        def add(name, mutate, expected_gap):
            item = copy.deepcopy(self.delegation)
            mutate(item)
            blocked_cases.append((name, item, expected_gap))

        def replace_amount(old, new):
            def mutate(d):
                d["documents"][1]["text"] = d["documents"][1]["text"].replace(
                    old, new, 1)
            return mutate

        add("missing_unit", replace_amount("145741.63万元", "145741.63"), "missing_unit:C")
        add("unknown_currency", replace_amount("145741.63万元", "145741.63美元"),
            "unit_mismatch:C:美元")
        add("unicode_minus", replace_amount("145741.63万元", "−145741.63万元"),
            "negative_amount:C")
        add("missing_prior_source", lambda d: d["prior"].pop("source"), "missing_prior_source")
        add("missing_doc_source", lambda d: d["documents"][1].__setitem__("source", ""),
            "missing_document_source:C")
        for name, delegation, expected_gap in blocked_cases:
            with self.subTest(name=name):
                path = self.write_delegation("s1sup_" + name, delegation)
                rc, data, out, stdout, stderr = self.run_event("s1sup_" + name, path)
                self.assertEqual(0, rc, stderr + stdout)
                report = json.loads((out / "report.json").read_text())
                self.assertEqual("blocked", report["status"])
                self.assertEqual(0, report["cost"]["local_execution_attempts"])
                self.assertTrue(any(expected_gap in g for g in report["gaps"]),
                                (expected_gap, report["gaps"]))

        # At 10:59:59 the 11:00 correction is not acquired; future body unit must not alter current decision.
        future_content = copy.deepcopy(self.delegation)
        future_content["as_of"] = "2025-04-26T10:59:59+08:00"
        future_content["documents"][1]["text"] = future_content["documents"][1]["text"].replace("万元", "元", 1)
        path = self.write_delegation("s1sup_future_content", future_content)
        rc, data, out, stdout, stderr = self.run_event("s1sup_future_content", path)
        self.assertEqual(0, rc, stderr + stdout)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("prior_retained", report["status"])
        self.assertEqual(0, report["cost"]["local_execution_attempts"])
        self.assertFalse(any("unit_mismatch" in g for g in report["gaps"]))

        # One day before the correction publication/availability, future doc must not block.
        day_before = copy.deepcopy(self.delegation)
        day_before["as_of"] = "2025-04-25T12:00:00+08:00"
        path = self.write_delegation("s1sup_day_before", day_before)
        rc, data, out, stdout, stderr = self.run_event("s1sup_day_before", path)
        self.assertEqual(0, rc, stderr + stdout)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("prior_retained", report["status"])
        self.assertFalse(any("published_after_as_of" in g for g in report["gaps"]))

        # Acquired before cutoff yet published in the future is still contradictory and blocked.
        contradiction = copy.deepcopy(self.delegation)
        contradiction["as_of"] = "2025-04-25T12:00:00+08:00"
        contradiction["documents"][1]["available_at"] = "2025-04-25T11:00:00+08:00"
        contradiction["documents"][1]["published_on"] = "2025-04-26"
        path = self.write_delegation("s1sup_contradiction", contradiction)
        rc, data, out, stdout, stderr = self.run_event("s1sup_contradiction", path)
        self.assertEqual(0, rc, stderr + stdout)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("blocked", report["status"])
        self.assertTrue(any("published_after_as_of:C" in g for g in report["gaps"]))

    def test_both_same_wrong_worker_and_reviewer_disagreement_not_adopted(self):
        wrong = self._write_worker(
            "wrong_worker.py",
            self._custom_worker_prefix() +
            "docs = [d for d in packet['documents'] if d.get('kind') != 'correction']\n"
            "fields = team_model.extract_analyst_fields(docs)\n"
            "ans = team_model.build_answer(packet, fields, 'wrong_original_only')\n"
            "print(json.dumps(ans, ensure_ascii=False, sort_keys=True))\n")
        rc, data, out, stdout, stderr = self.run_event("wrong", extra=["--worker", str(wrong)])
        self.assertEqual(0, rc, stderr + stdout)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("pending_review", report["status"])
        for role in ("analyst", "reviewer"):
            self.assertTrue(any(g.startswith(f"verification_failed:{role}:") for g in report["gaps"]))
            self.assertEqual("sealed", report["roles"][role]["status"])
        self.assertEqual(report["roles"]["analyst"]["output"]["judgment"],
                         report["roles"]["reviewer"]["output"]["judgment"])
        self.assertEqual(report["roles"]["analyst"]["output"]["ratio_pct"],
                         report["roles"]["reviewer"]["output"]["ratio_pct"])

        disagreement = self._write_worker(
            "disagree_worker.py",
            self._custom_worker_prefix() +
            "ans = team_model.answer_for_packet(packet)\n"
            "if packet['role'] == 'reviewer':\n"
            "    ans.update({'judgment': 'insufficient', 'ratio_pct': None,\n"
            "                'missing_evidence': ['missing_current'],\n"
            "                'current_amount': None, 'current_citation': None,\n"
            "                'citations': [ans['base_citation']] if ans.get('base_citation') else [],\n"
            "                'basis': 'controlled reviewer disagreement fixture'})\n"
            "print(json.dumps(ans, ensure_ascii=False, sort_keys=True))\n")
        rc, data, out, stdout, stderr = self.run_event(
            "disagreement", extra=["--worker", str(disagreement)])
        self.assertEqual(0, rc, stderr + stdout)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("pending_review", report["status"])
        self.assertIsNone(report["decision"]["adopted_judgment"])
        self.assertEqual("below", report["roles"]["analyst"]["output"]["judgment"])
        self.assertEqual("insufficient", report["roles"]["reviewer"]["output"]["judgment"])
        self.assertTrue(report["roles"]["reviewer"]["output"]["missing_evidence"])
        self.assertTrue(any(g.startswith("verification_failed:reviewer:") for g in report["gaps"]))

    def test_missing_critical_correction_amount_returns_gap_and_no_adoption(self):
        broken = copy.deepcopy(self.delegation)
        broken["documents"][1]["text"] = (
            "更正2024年度合并营业总收入为暂不能确认，较原快报下调5.50%。"
            "营业利润同比增加20.40%。更正快报未经审计，后续以年报为准。")
        path = self.write_delegation("broken", broken)
        rc, data, out, stdout, stderr = self.run_event("broken", path)
        self.assertEqual(0, rc, stderr + stdout)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("pending_review", report["status"])
        self.assertEqual(2, report["cost"]["local_execution_attempts"])
        self.assertTrue(any("missing_current" in g for g in report["gaps"]))
        self.assertIsNone(report["decision"]["adopted_judgment"])
        self.assertFalse(report["decision"]["owner_intervention_required"])

    def test_recovery_after_first_sealed_and_after_dispatch_without_rerun(self):
        rc, data, out, stdout, stderr = self.run_event(
            "recover_first", extra=["--stop-after-first"])
        self.assertEqual(0, rc, stderr + stdout)
        state = json.loads((out / "work_state.json").read_text())
        self.assertEqual(1, state["attempts_used"])
        self.assertEqual("sealed", state["roles"]["analyst"]["status"])
        self.assertEqual("not_started", state["roles"]["reviewer"]["status"])
        first_hash = state["roles"]["analyst"]["artifact_sha256"]
        first_flow = state["roles"]["analyst"]["flow_id"]
        rc, data, _, stdout, stderr = self.resume_event(out)
        self.assertEqual(0, rc, stderr + stdout)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("adopted", report["status"])
        self.assertEqual(2, report["cost"]["local_execution_attempts"])
        self.assertEqual(first_hash, report["roles"]["analyst"]["artifact_sha256"])
        self.assertEqual(first_flow, report["roles"]["analyst"]["flow_id"])

        rc, data, out2, stdout, stderr = self.run_event(
            "recover_dispatch", extra=["--stop-after-dispatch"])
        self.assertEqual(0, rc, stderr + stdout)
        state2 = json.loads((out2 / "work_state.json").read_text())
        self.assertEqual("dispatched_unsealed", state2["roles"]["analyst"]["status"])
        dispatched_flow = state2["roles"]["analyst"]["flow_id"]
        self.assertEqual(1, state2["attempts_used"])
        rc, data, _, stdout, stderr = self.resume_event(out2)
        self.assertEqual(0, rc, stderr + stdout)
        report2 = json.loads((out2 / "report.json").read_text())
        self.assertEqual("adopted", report2["status"])
        self.assertEqual(2, report2["cost"]["local_execution_attempts"])
        self.assertEqual(dispatched_flow, report2["roles"]["analyst"]["flow_id"])

    def test_tamper_content_change_and_unconfirmed_attempt_stop(self):
        rc, _, out, stdout, stderr = self.run_event(
            "tamper", extra=["--stop-after-first"])
        self.assertEqual(0, rc, stderr + stdout)
        artifact = out / "sealed" / "analyst.artifact.json"
        artifact.write_bytes(artifact.read_bytes() + b" ")
        rc, data, _, stdout, stderr = self.resume_event(out)
        self.assertEqual(0, rc, stderr + stdout)
        report = json.loads((out / "report.json").read_text())
        self.assertEqual("pending_review", report["status"])
        self.assertEqual(1, report["cost"]["local_execution_attempts"])
        self.assertTrue(any(g.startswith("sealed_artifact_changed:analyst") for g in report["gaps"]))
        self.assertEqual("not_started", json.loads((out / "work_state.json").read_text())["roles"]["reviewer"]["status"])

        rc, _, out_change, stdout, stderr = self.run_event(
            "change", extra=["--stop-after-first"])
        self.assertEqual(0, rc, stderr + stdout)
        changed = copy.deepcopy(self.delegation)
        changed["mandate"] = changed["mandate"] + " 变更后文本"
        changed_path = self.write_delegation("changed", changed)
        rc, data, _, stdout, stderr = self.resume_event(out_change, changed_path)
        self.assertEqual(1, rc, stderr + stdout)
        self.assertFalse(data["ok"])
        self.assertIn("content_changed", data["gaps"])
        self.assertEqual(1, data["attempts_used"])
        self.assertEqual("not_started", json.loads((out_change / "work_state.json").read_text())["roles"]["reviewer"]["status"])
        self.assertFalse((out_change / "report.json").exists())

        rc, _, out_pending, stdout, stderr = self.run_event(
            "pending", extra=["--stop-after-dispatch"])
        self.assertEqual(0, rc, stderr + stdout)
        state_path = out_pending / "work_state.json"
        st = json.loads(state_path.read_text())
        st["roles"]["analyst"]["flow_id"] = "flow_missing"
        st["roles"]["analyst"]["idempotency_key"] = "missing-key"
        state_path.write_text(json.dumps(st, ensure_ascii=False, indent=2) + "\n")
        rc, data, _, stdout, stderr = self.resume_event(out_pending)
        self.assertEqual(0, rc, stderr + stdout)
        report_pending = json.loads((out_pending / "report.json").read_text())
        self.assertEqual("pending_review", report_pending["status"])
        self.assertEqual(1, report_pending["cost"]["local_execution_attempts"])
        self.assertTrue(any(g.startswith("unconfirmed_attempt:analyst") for g in report_pending["gaps"]))

    def test_reopen_and_resume_invalidate_damaged_completed_evidence(self):
        rc, _, out, stdout, stderr = self.run_event("s3_completed")
        self.assertEqual(0, rc, stderr + stdout)
        report_path = out / "report.json"
        state_path = out / "work_state.json"
        historical_report_hash = sha(report_path)
        historical_state_hash = sha(state_path)
        artifact = out / "sealed" / "reviewer.artifact.json"
        artifact.write_text("{}\n")
        for args in (("reopen", "--out", out),
                     ("resume", "--controller", CONTROLLER, "--runner", RUNNER, "--out", out)):
            rc, data, stdout, stderr = run_cli_json(*args)
            self.assertEqual(1, rc, stderr + stdout)
            self.assertFalse(data["ok"])
            self.assertEqual("invalidated", data["decision_status"])
            self.assertEqual("invalidated_evidence", data["status"])
            self.assertIsNone(data["adopted_judgment"])
            self.assertIsNone(data["adopted_ratio_pct"])
            self.assertFalse(data["current_adoption_valid"])
            self.assertIn("sealed_artifact_changed:reviewer", data["integrity_gaps"])
            self.assertEqual(2, data["attempts_used"])
            historical = data["historical_adoption"]
            self.assertEqual("adopted", historical["status"])
            self.assertEqual("below", historical["adopted_judgment"])
            self.assertEqual(historical_report_hash, historical["report_sha256"])
            self.assertEqual(historical_report_hash, sha(report_path))
            self.assertEqual(historical_state_hash, sha(state_path))

    def test_damaged_internal_delegation_copy_blocks_resume_and_reopen(self):
        rc, _, out, stdout, stderr = self.run_event(
            "s3_copy", extra=["--stop-after-first"])
        self.assertEqual(0, rc, stderr + stdout)
        copy_path = out / "sealed" / "delegation.json"
        copy = json.loads(copy_path.read_text())
        copy["budget"]["max_attempts"] = 0
        copy_path.write_text(json.dumps(copy, ensure_ascii=False, indent=2) + "\n")
        state_before = sha(out / "work_state.json")
        rc, data, _, stdout, stderr = self.resume_event(out)
        self.assertEqual(1, rc, stderr + stdout)
        self.assertFalse(data["ok"])
        self.assertEqual("rejected_external_copy_damaged", data["status"])
        self.assertIn("delegation_copy_changed", data["gaps"])
        self.assertEqual(1, data["attempts_used"])
        self.assertEqual(state_before, sha(out / "work_state.json"))
        state = json.loads((out / "work_state.json").read_text())
        self.assertEqual("not_started", state["roles"]["reviewer"]["status"])
        self.assertTrue((out / "recovery_refusal.json").is_file())
        self.assertFalse((out / "report.json").exists())
        # Reopen also reports the internal copy gap without granting validity.
        rc, data, stdout, stderr = run_cli_json("reopen", "--out", out)
        self.assertEqual(1, rc, stderr + stdout)
        self.assertFalse(data["ok"])
        self.assertIn("delegation_copy_changed", data["integrity_gaps"])
        # Completed work: deleting internal copy invalidates current adoption view.
        rc, _, out2, stdout, stderr = self.run_event("s3_copy_completed")
        self.assertEqual(0, rc, stderr + stdout)
        (out2 / "sealed" / "delegation.json").unlink()
        rc, data, stdout, stderr = run_cli_json("reopen", "--out", out2)
        self.assertEqual(1, rc, stderr + stdout)
        self.assertFalse(data["ok"])
        self.assertIn("delegation_copy_missing", data["integrity_gaps"])
        self.assertIsNone(data["adopted_judgment"])
        self.assertEqual("adopted", data["historical_adoption"]["status"])

    def test_changing_input_amount_flips_adopted_decision_without_code_change(self):
        original = expected_judgment_ratio(self.delegation)
        rc, _, out_a, stdout, stderr = self.run_event("flip_original")
        self.assertEqual(0, rc, stderr + stdout)
        report_a = json.loads((out_a / "report.json").read_text())
        self.assertEqual("adopted", report_a["status"])
        self.assertEqual(original[0], report_a["decision"]["adopted_judgment"])
        changed = copy.deepcopy(self.delegation)
        changed["documents"][1]["text"] = re.sub(
            r"145741\.63", "200000.00", changed["documents"][1]["text"])
        changed_expected = expected_judgment_ratio(changed)
        rc, _, out_b, stdout, stderr = self.run_event(
            "flip_changed", self.write_delegation("flip_changed", changed))
        self.assertEqual(0, rc, stderr + stdout)
        report_b = json.loads((out_b / "report.json").read_text())
        self.assertEqual("adopted", report_b["status"])
        self.assertEqual(changed_expected[0], report_b["decision"]["adopted_judgment"])
        self.assertEqual(changed_expected[1], report_b["decision"]["adopted_ratio_pct"])
        self.assertNotEqual(report_a["decision"]["adopted_judgment"],
                            report_b["decision"]["adopted_judgment"])
        self.assertEqual("meets", report_b["decision"]["adopted_judgment"])


if __name__ == "__main__":
    unittest.main()
