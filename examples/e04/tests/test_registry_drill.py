import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

DRILL = Path(__file__).resolve().parents[1] / "registry_drill.py"


class RegistryDrillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="e04-registry-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_offline_registration_and_recovery_drill(self):
        out = self.tmp / "drill"
        proc = subprocess.run(
            [sys.executable, str(DRILL), "drill", "--out", str(out)],
            capture_output=True, text=True, timeout=60,
            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
        self.assertEqual(0, proc.returncode, proc.stderr + proc.stdout)
        report = json.loads((out / "registry_drill_report.json").read_text())
        self.assertTrue(report["ok"])
        self.assertEqual(0, report["real_agent_calls"])
        self.assertTrue(report["simulated_only"])
        checks = {item["name"]: item["passed"] for item in report["checks"]}
        for name in (
            "registered_persisted_before_launch",
            "registered_without_receipt_not_relaunched",
            "alias_of_registered_without_receipt_not_relaunched",
            "registered_without_receipt_slot_kept",
            "completed_without_receipt_rejected",
            "completed_not_repeated",
            "alias_of_completed_reused_not_repeated",
            "attempt_id_input_conflict_rejected",
            "attempt_id_role_conflict_rejected",
            "aliases_and_conflicts_do_not_consume_slots",
            "different_roles_same_input_allowed_independently",
            "failed_attempt_not_repeated",
            "failed_alias_not_repeated",
            "eleventh_rejected_budget_exhausted",
            "final_snapshot_ten_slots",
            "recovery_after_budget_still_no_relaunch",
            "recovery_after_budget_alias_completed_reused",
        ):
            self.assertTrue(checks.get(name), name)
        self.assertEqual(10, report["final_snapshot"]["used"])
        self.assertEqual(0, report["final_snapshot"]["remaining"])

    def test_drill_rejects_receiptless_completion_role_change_and_aliases(self):
        store = self.tmp / "manual" / "registry.json"

        def call(*args):
            proc = subprocess.run(
                [sys.executable, str(DRILL), *args, "--store", str(store)],
                capture_output=True, text=True, timeout=30,
                env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
            self.assertEqual(0, proc.returncode, proc.stderr + proc.stdout)
            return json.loads(proc.stdout)

        first = call("request", "--attempt", "b1", "--role", "R1", "--input-sha", "x")
        self.assertEqual("registered", first["decision"])
        self.assertTrue(first["launch"])
        no_receipt = call("outcome", "--attempt", "b1", "--outcome", "completed")
        self.assertEqual("reject", no_receipt["decision"])
        self.assertEqual("missing_receipt", no_receipt["reason"])
        role_changed = call("request", "--attempt", "b1", "--role", "R2", "--input-sha", "x")
        self.assertEqual("reject", role_changed["decision"])
        self.assertEqual("attempt_id_role_conflict", role_changed["reason"])
        alias_no_receipt = call("request", "--attempt", "b2", "--role", "R1", "--input-sha", "x")
        self.assertEqual("do_not_relaunch", alias_no_receipt["decision"])
        self.assertFalse(alias_no_receipt["launch"])
        self.assertEqual("b1", alias_no_receipt.get("alias_of"))
        different_role = call("request", "--attempt", "b2", "--role", "R2", "--input-sha", "x")
        self.assertEqual("registered", different_role["decision"])
        self.assertTrue(different_role["launch"])
        self.assertEqual(2, different_role["slot"])
        snap = call("snapshot")
        self.assertEqual(2, snap["used"])

    def test_drill_refuses_existing_output_directory(self):
        out = self.tmp / "exists"
        out.mkdir()
        proc = subprocess.run(
            [sys.executable, str(DRILL), "drill", "--out", str(out)],
            capture_output=True, text=True, timeout=60)
        self.assertNotEqual(0, proc.returncode)


if __name__ == "__main__":
    unittest.main()
