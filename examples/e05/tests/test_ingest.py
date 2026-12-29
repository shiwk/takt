import copy
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

E05_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(E05_DIR))
import ingest  # noqa: E402
import team_model  # noqa: E402

INGEST_CLI = E05_DIR / "ingest.py"


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class IngestTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="e05-ingest-"))
        self.base = self.tmp / "base"
        self.base.mkdir()
        self.delegation = {
            "work_id": "TEST-WORK-1",
            "as_of": "2025-01-02T12:00:00+08:00",
            "mandate": "核查测试公司2024年度营业总收入同比增幅是否达到10%。",
            "threshold_pct": "10",
            "unit": "万元",
            "prior": {"revision": 1, "judgment": "meets", "source": "O"},
            "documents": [
                {"id": "O", "published_on": "2025-01-01",
                 "available_at": "2025-01-01T12:00:00+08:00", "source": "T-1",
                 "kind": "original",
                 "text": "2024年度合并营业总收入120.00万元，2023年同期合并营业总收入100.00万元。快报未经审计。"},
                {"id": "C", "published_on": "2025-01-02",
                 "available_at": "2025-01-02T11:00:00+08:00", "source": "T-2",
                 "kind": "correction", "replaces": "O",
                 "text": "更正2024年度合并营业总收入为105.00万元，上年同期数沿用，较原快报下调12.50%。营业利润同比增加20.40%。更正快报未经审计。"},
            ],
            "appointments": {"lead": "L-T", "analyst": "A-T", "reviewer": "V-T"},
            "budget": {"max_attempts": 2},
        }
        self.delegation_path = self.base / "delegation.json"
        self.delegation_raw = (json.dumps(self.delegation, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        self.delegation_path.write_bytes(self.delegation_raw)
        self.public_sha = team_model.public_input_sha256(self.delegation)
        self.sealed = self._make_sealed()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _role_response(self, role, member, attempt, flow):
        packet = team_model.packet_for_role(self.delegation, role, member)
        answer = team_model.answer_for_packet(packet)
        artifact_rel = f"artifacts/{role}.json"
        artifact_path = self.base / artifact_rel
        artifact_path.parent.mkdir(exist_ok=True)
        raw = (json.dumps(answer, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        artifact_path.write_bytes(raw)
        job_id = "job-" + role
        lease_id = "lease-" + role
        return {
            "work_id": "TEST-WORK-1", "role": role, "member_id": member,
            "attempt_id": f"{job_id}:{lease_id}", "flow_id": flow, "job_id": job_id,
            "lease_id": lease_id, "runner_id": "runner-test",
            "input_sha256": self.public_sha, "status": "ok",
            "source": "local_takt", "artifact_path": artifact_rel,
            "artifact_sha256": sha(raw), "output": answer,
            "receipt": {"source": "local_deterministic", "measure": "not_applicable",
                        "total": None, "details": {}},
        }

    def _make_sealed(self):
        return {
            "schema": "r9-sealed-responses-v1",
            "work_id": "TEST-WORK-1",
            "input_version": "TEST-WORK-1:" + self.public_sha[:12],
            "delegation_sha256": sha(self.delegation_raw),
            "public_input_sha256": self.public_sha,
            "expected_roles": ["analyst", "reviewer"],
            "responses": [
                self._role_response("analyst", "A-T", "att-a", "flow-a"),
                self._role_response("reviewer", "V-T", "att-v", "flow-v"),
            ],
        }

    def _verify(self, sealed_obj=None, name="run", via_cli=False, controller_usage=None):
        sealed_path = self.base / f"sealed_{name}.json"
        sealed_path.write_text(json.dumps(sealed_obj or self.sealed, ensure_ascii=False, indent=2))
        out = self.tmp / f"out_{name}"
        if via_cli:
            proc = subprocess.run(
                [sys.executable, str(INGEST_CLI), "verify", "--delegation",
                 str(self.delegation_path), "--sealed", str(sealed_path),
                 "--out", str(out)], capture_output=True, text=True,
                timeout=30, env={**__import__("os").environ,
                                 "PYTHONDONTWRITEBYTECODE": "1"})
            report = json.loads((out / "ingestion_report.json").read_text())
            return report, proc.returncode
        report = ingest.verify_ingestion(self.delegation_path, sealed_path, out,
                                         controller_usage)
        return report, 0 if report["ok"] else 1

    def test_complete_sealed_roles_replay_and_local_no_token_bill(self):
        report, rc = self._verify(via_cli=True)
        self.assertEqual(0, rc)
        self.assertTrue(report["ok"], report["gaps"])
        self.assertEqual([], report["missing_evidence"])
        self.assertEqual([], report["gaps"])
        self.assertEqual(["analyst", "reviewer"], report["expected_roles"])
        for role in ("analyst", "reviewer"):
            self.assertEqual(1, len(report["roles"][role]))
            self.assertEqual("matched", report["roles"][role][0]["replay_status"])
        accounting = report["usage_accounting"]
        self.assertEqual("unverified", accounting["takt_measured_status"])
        self.assertIsNone(accounting["takt_measured_tokens"])
        self.assertEqual(2, len(accounting["local_not_billed_attempt_ids"]))
        self.assertEqual([], accounting["non_takt_usage_excluded"])
        self.assertEqual([], accounting["self_reported_usage"])

    def test_missing_role_and_duplicate_role_are_missing_evidence(self):
        missing = copy.deepcopy(self.sealed)
        missing["responses"] = [r for r in missing["responses"] if r["role"] != "reviewer"]
        report, rc = self._verify(missing, "missing")
        self.assertEqual(1, rc)
        self.assertFalse(report["ok"])
        self.assertIn("missing_role:reviewer", report["missing_evidence"])
        duplicate = copy.deepcopy(self.sealed)
        duplicate["responses"].append(copy.deepcopy(duplicate["responses"][0]))
        duplicate["responses"][-1]["attempt_id"] = "att-a-dup"
        report, _ = self._verify(duplicate, "duplicate")
        self.assertFalse(report["ok"])
        self.assertTrue(any(g.startswith("duplicate_role:analyst") for g in report["gaps"]))

    def test_artifact_tamper_and_replay_mismatch_are_rejected(self):
        tampered = copy.deepcopy(self.sealed)
        artifact = self.base / tampered["responses"][0]["artifact_path"]
        artifact.write_bytes(artifact.read_bytes() + b" ")
        report, _ = self._verify(tampered, "tamper")
        self.assertFalse(report["ok"])
        self.assertIn("artifact_hash_mismatch:analyst", report["gaps"])
        # Restore artifact and create a self-consistent but wrong replay value.
        self.sealed = self._make_sealed()
        wrong = copy.deepcopy(self.sealed)
        response = wrong["responses"][0]
        bad_output = copy.deepcopy(response["output"])
        bad_output["ratio_pct"] = "99.99"
        bad_output["judgment"] = "meets"
        raw = (json.dumps(bad_output, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        bad_path = self.base / "artifacts" / "analyst_wrong.json"
        bad_path.write_bytes(raw)
        response["artifact_path"] = "artifacts/analyst_wrong.json"
        response["artifact_sha256"] = sha(raw)
        response["output"] = bad_output
        report, _ = self._verify(wrong, "wrong_replay")
        self.assertFalse(report["ok"])
        self.assertTrue(any(g.startswith("replay_mismatch:analyst") for g in report["gaps"]))

    def test_shared_initial_accounting_requires_independent_controller_usage(self):
        shared = copy.deepcopy(self.sealed)
        for response in shared["responses"]:
            response["consumed_initial_attempts"] = ["init-1"]
            response["receipt"] = {"source": "takt_runner", "measure": "measured",
                                   "total": 50, "unit": "tokens", "details": {}}
        analyst = shared["responses"][0]
        reviewer = shared["responses"][1]
        controller_usage = {"records": [
            {"origin": "takt_controller_usage_query", "attempt_id": analyst["attempt_id"],
             "job_id": analyst["job_id"], "lease_id": analyst["lease_id"],
             "runner_id": "runner-test", "work_id": "TEST-WORK-1", "unit": "tokens",
             "measure": "measured", "total": 50, "event_id": "evt-a", "source": "takt_runner"},
            {"origin": "takt_controller_usage_query", "attempt_id": reviewer["attempt_id"],
             "job_id": reviewer["job_id"], "lease_id": reviewer["lease_id"],
             "runner_id": "runner-test", "work_id": "TEST-WORK-1", "unit": "tokens",
             "measure": "measured", "total": 50, "event_id": "evt-v", "source": "takt_runner"},
            {"origin": "takt_controller_usage_query", "attempt_id": "init-1",
             "job_id": "job-init", "lease_id": "lease-init",
             "runner_id": "runner-test", "work_id": "TEST-WORK-1", "unit": "tokens",
             "measure": "measured", "total": 130, "event_id": "evt-init", "source": "takt_runner"},
        ]}
        report, _ = self._verify(shared, "shared", controller_usage=controller_usage)
        self.assertTrue(report["ok"], report["gaps"])
        accounting = report["usage_accounting"]
        # Offline file declarations are attributable but never verified Takt measurements.
        self.assertEqual("unverified", accounting["takt_measured_status"])
        self.assertIsNone(accounting["takt_measured_tokens"])
        self.assertEqual([], accounting["verified_takt_measured_attempt_ids"])
        self.assertEqual("attributable_unverified_declaration", accounting["imported_declaration_status"])
        self.assertEqual(230, accounting["imported_declaration_tokens"])
        self.assertEqual(["init-1"], accounting["shared_initial_attempt_ids"])
        self.assertEqual(130, accounting["shared_initial_unverified_declared_tokens"])
        self.assertEqual(
            180,
            accounting["role_attributed_unverified_declared_tokens"]["analyst"]["attributed_unverified_declared_tokens"])
        self.assertEqual(
            180,
            accounting["role_attributed_unverified_declared_tokens"]["reviewer"]["attributed_unverified_declared_tokens"])
        self.assertEqual(130, accounting["deduplicated_shared_declared_tokens"])

        # Spoofing a trusted-looking source string in the sealed receipt is not enough.
        spoof = copy.deepcopy(shared)
        spoof["responses"][0]["receipt"] = {
            "source": "claude-code-cli", "measure": "measured", "total": 999999, "details": {}}
        report, _ = self._verify(spoof, "spoof")
        self.assertFalse(report["ok"])
        self.assertIn(f"usage_claim_unverified:{analyst['attempt_id']}:claude-code-cli",
                      report["gaps"])
        self.assertIsNone(report["usage_accounting"]["takt_measured_tokens"])
        self.assertGreaterEqual(len(report["usage_accounting"]["self_reported_usage"]), 1)
        self.assertIn(999999, [item["total"] for item in
                               report["usage_accounting"]["self_reported_usage"]])

        spoof_fixture = copy.deepcopy(self.sealed)
        spoof_fixture["responses"][0]["source"] = "controlled_fixture"
        spoof_fixture["responses"][0]["receipt"] = {
            "source": "takt_usage", "measure": "measured", "total": 999999, "details": {}}
        report, _ = self._verify(spoof_fixture, "spoof_fixture")
        self.assertFalse(report["ok"])
        self.assertIn(f"usage_claim_unverified:{analyst['attempt_id']}:takt_usage",
                      report["gaps"])
        self.assertIsNone(report["usage_accounting"]["takt_measured_tokens"])

        excluded = copy.deepcopy(self.sealed)
        excluded["responses"][0]["receipt"] = {
            "source": "tool_interaction", "measure": "measured", "total": 999, "details": {}}
        report, _ = self._verify(excluded, "excluded")
        self.assertFalse(report["ok"])
        self.assertIn(f"usage_not_takt_measured:{analyst['attempt_id']}:tool_interaction",
                      report["gaps"])
        self.assertIsNone(report["usage_accounting"]["takt_measured_tokens"])
        self.assertEqual(1, len(report["usage_accounting"]["non_takt_usage_excluded"]))

        dev_source = copy.deepcopy(self.sealed)
        dev_source["responses"][1]["source"] = "dev_session"
        report, _ = self._verify(dev_source, "dev_source")
        self.assertFalse(report["ok"])
        self.assertIn("response_not_takt_execution:reviewer:dev_session", report["gaps"])

    def test_controller_usage_file_is_only_attributable_and_invalid_rows_rejected(self):
        analyst = self.sealed["responses"][0]
        # Unrelated declaration with all fields but no sealed attempt must be rejected.
        unrelated = {"records": [{
            "origin": "takt_controller_usage_query", "work_id": "TEST-WORK-1",
            "attempt_id": "J:L", "job_id": "J", "lease_id": "L",
            "runner_id": "runner-test", "unit": "tokens", "measure": "measured",
            "event_id": "evt-x", "total": 999999, "source": "takt_runner"}]}
        report, _ = self._verify(self.sealed, "unrelated_usage", controller_usage=unrelated)
        self.assertFalse(report["ok"])
        self.assertIn("controller_usage_unmatched_attempt:J:L", report["gaps"])
        self.assertIsNone(report["usage_accounting"]["takt_measured_tokens"])
        self.assertIsNone(report["usage_accounting"]["imported_declaration_tokens"])
        self.assertNotIn(999999, report["usage_accounting"]["role_attributed_unverified_declared_tokens"].values())

        # Matching local rule attempt + external declaration: declaration conflicts with local receipt.
        matching = {"records": [{
            "origin": "takt_controller_usage_query", "work_id": "TEST-WORK-1",
            "attempt_id": analyst["attempt_id"], "job_id": analyst["job_id"],
            "lease_id": analyst["lease_id"], "runner_id": "runner-test",
            "unit": "tokens", "measure": "measured", "event_id": "evt-a",
            "total": 999999, "source": "takt_runner"}]}
        report, _ = self._verify(self.sealed, "local_conflict_usage", controller_usage=matching)
        self.assertFalse(report["ok"])
        self.assertIn(f"usage_declaration_conflicts_with_local_receipt:{analyst['attempt_id']}",
                      report["gaps"])
        self.assertIsNone(report["usage_accounting"]["takt_measured_tokens"])
        self.assertIsNone(report["usage_accounting"]["imported_declaration_tokens"])

        # Incomplete declaration (missing event_id) is not valid cost.
        incomplete = {"records": [{
            "origin": "takt_controller_usage_query", "work_id": "TEST-WORK-1",
            "attempt_id": "init-incomplete", "job_id": "job-i", "lease_id": "lease-i",
            "runner_id": "runner-test", "unit": "tokens", "measure": "measured",
            "total": 777, "source": "takt_runner"}]}
        report, _ = self._verify(self.sealed, "incomplete_usage", controller_usage=incomplete)
        self.assertFalse(report["ok"])
        self.assertTrue(any(g.startswith("controller_usage_incomplete:init-incomplete")
                            for g in report["gaps"]))
        self.assertIsNone(report["usage_accounting"]["takt_measured_tokens"])
        self.assertIsNone(report["usage_accounting"]["imported_declaration_tokens"])

        # Conflicting duplicate declarations invalidate the attempt; first row is not kept as cost.
        shared = copy.deepcopy(self.sealed)
        for response in shared["responses"]:
            response["consumed_initial_attempts"] = ["init-1"]
            response["receipt"] = {"source": "takt_runner", "measure": "measured",
                                   "total": 50, "unit": "tokens", "details": {}}
        aid = shared["responses"][0]["attempt_id"]
        conflict_rows = {"records": [
            {"origin": "takt_controller_usage_query", "work_id": "TEST-WORK-1",
             "attempt_id": aid, "job_id": shared["responses"][0]["job_id"],
             "lease_id": shared["responses"][0]["lease_id"], "runner_id": "runner-test",
             "unit": "tokens", "measure": "measured", "event_id": "evt-a", "total": 50,
             "source": "takt_runner"},
            {"origin": "takt_controller_usage_query", "work_id": "TEST-WORK-1",
             "attempt_id": aid, "job_id": shared["responses"][0]["job_id"],
             "lease_id": shared["responses"][0]["lease_id"], "runner_id": "runner-test",
             "unit": "tokens", "measure": "measured", "event_id": "evt-a2", "total": 51,
             "source": "takt_runner"},
        ]}
        report, _ = self._verify(shared, "conflict_usage", controller_usage=conflict_rows)
        self.assertFalse(report["ok"])
        self.assertIn(f"controller_usage_conflict:{aid}", report["gaps"])
        self.assertIsNone(report["usage_accounting"]["takt_measured_tokens"])
        self.assertNotEqual(50, report["usage_accounting"]["imported_declaration_tokens"])
        self.assertNotEqual(51, report["usage_accounting"]["imported_declaration_tokens"])

    def test_missing_receipt_and_identity_version_mismatches_are_explicit_gaps(self):
        missing = copy.deepcopy(self.sealed)
        analyst = missing["responses"][0]
        analyst.pop("receipt", None)
        report, _ = self._verify(missing, "missing_receipt")
        self.assertFalse(report["ok"])
        self.assertIn(f"missing_receipt:{analyst['attempt_id']}", report["missing_evidence"])
        self.assertEqual("matched", report["roles"]["analyst"][0]["replay_status"])
        self.assertIsNone(report["usage_accounting"]["takt_measured_tokens"])
        self.assertEqual("unverified", report["usage_accounting"]["takt_measured_status"])
        self.assertEqual([analyst["attempt_id"]],
                         report["usage_accounting"]["missing_receipt_attempt_ids"])

        fake_version = copy.deepcopy(self.sealed)
        fake_version["input_version"] = "fake"
        report, _ = self._verify(fake_version, "fake_version")
        self.assertFalse(report["ok"])
        self.assertIn("input_version_mismatch", report["gaps"])

        fake_attempt = copy.deepcopy(self.sealed)
        fake_attempt["responses"][0]["attempt_id"] = "attempt-fake"
        report, _ = self._verify(fake_attempt, "fake_attempt")
        self.assertFalse(report["ok"])
        self.assertIn("attempt_id_binding_mismatch:analyst", report["gaps"])


if __name__ == "__main__":
    unittest.main()
