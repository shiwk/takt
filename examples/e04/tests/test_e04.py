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

E04_DIR = Path(__file__).resolve().parents[1]
E04 = E04_DIR / "e04.py"
SIM = E04_DIR / "sim_claude_cli.py"
PUBLIC_TASK = E04_DIR / "public_task.json"
CAPSULE_DIR = (Path(os.environ["TAKT_CAPSULE_DIR"])
               if os.environ.get("TAKT_CAPSULE_DIR")
               else E04_DIR.parents[2] / "capsule")
WORKER = CAPSULE_DIR / "adapters" / "claude_code" / "claude_experiment_worker.py"


def run_cli(*args, timeout=240):
    proc = subprocess.run(
        [sys.executable, str(E04), *map(str, args)],
        capture_output=True, text=True, timeout=timeout,
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
    return proc.returncode, proc.stdout, proc.stderr


class E04Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="e04-test-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_admission_evidence_is_read_only_and_zero_calls(self):
        out = self.tmp / "admission"
        rc, stdout, stderr = run_cli("admission", "--out", out)
        self.assertEqual(0, rc, stderr + stdout)
        evidence = json.loads((out / "admission_evidence.json").read_text())
        self.assertEqual(0, evidence["real_calls_made"])
        self.assertFalse(evidence["ready_for_real"])
        self.assertTrue(evidence["blockers"])
        self.assertFalse(evidence["privacy"]["keys_read"])
        self.assertFalse(evidence["privacy"]["raw_environment_read"])
        self.assertFalse(evidence["privacy"]["settings_files_read"])
        self.assertIn("claude_version", evidence)
        max_turns = evidence["max_turns_support"]
        self.assertIn(max_turns["parser_support_status"],
                      ("supported", "unsupported", "not_verified", "cli_missing"))
        if max_turns["parser_supported"]:
            self.assertTrue(max_turns["parser_support_verified"])
            self.assertEqual("supported", max_turns["parser_support_status"])
        else:
            self.assertFalse(max_turns["parser_supported"])
            self.assertIn(max_turns["parser_support_status"],
                          ("unsupported", "not_verified", "cli_missing"))
        self.assertIn("restricted", evidence["subscription_entry"]["route_preservation"])

    def test_admission_without_cli_does_not_claim_installed_or_parser(self):
        out = self.tmp / "admission_no_cli"
        empty_bin = self.tmp / "empty_bin"
        empty_bin.mkdir()
        proc = subprocess.run(
            [sys.executable, str(E04), "admission", "--out", str(out)],
            capture_output=True, text=True, timeout=30,
            env={**os.environ, "PATH": str(empty_bin),
                 "PYTHONDONTWRITEBYTECODE": "1"})
        self.assertEqual(0, proc.returncode, proc.stderr + proc.stdout)
        evidence = json.loads((out / "admission_evidence.json").read_text())
        self.assertEqual("", evidence["claude_path"])
        self.assertFalse(evidence["claude_binary_found"])
        self.assertFalse(evidence["claude_installed"])
        self.assertFalse(evidence["subscription_entry"]["supported"])
        self.assertIn("not found", evidence["subscription_entry"]["observed"])
        self.assertNotIn("installed", evidence["subscription_entry"]["observed"].lower())
        self.assertFalse(evidence["max_turns_support"]["parser_supported"])
        self.assertFalse(evidence["max_turns_support"]["parser_support_verified"])
        self.assertEqual("cli_missing", evidence["max_turns_support"]["parser_support_status"])
        self.assertFalse(evidence["max_turns_support"]["help_lists_flag"])
        self.assertEqual(0, evidence["real_calls_made"])

    def test_admission_parser_support_uses_controlled_stubs(self):
        def make_stub(directory, mode):
            path = directory / "claude"
            if mode == "supported":
                body = (
                    "#!/bin/sh\n"
                    "case \"$1\" in\n"
                    "  --version) echo '2.1.358 (Claude Code)'; exit 0 ;;\n"
                    "  --help) echo 'Usage: claude [options]'; exit 0 ;;\n"
                    "  --max-turns) echo \"error: option '--max-turns <turns>' argument missing\" >&2; exit 1 ;;\n"
                    "  *) exit 1 ;;\n"
                    "esac\n")
            elif mode == "unsupported":
                body = (
                    "#!/bin/sh\n"
                    "case \"$1\" in\n"
                    "  --version) echo '2.1.358 (Claude Code)'; exit 0 ;;\n"
                    "  --help) echo 'Usage: claude [options]'; exit 0 ;;\n"
                    "  --max-turns) echo \"error: unknown option '--max-turns'\" >&2; exit 1 ;;\n"
                    "  *) exit 1 ;;\n"
                    "esac\n")
            else:
                body = (
                    "#!/bin/sh\n"
                    "case \"$1\" in\n"
                    "  --version) echo '2.1.358 (Claude Code)'; exit 0 ;;\n"
                    "  *) exit 1 ;;\n"
                    "esac\n")
            path.write_text(body)
            path.chmod(0o700)
            return directory

        cases = [
            ("supported", True, True, "supported"),
            ("unsupported", False, True, "unsupported"),
            ("version_only", False, False, "not_verified"),
        ]
        for mode, supported, verified, status in cases:
            with self.subTest(mode=mode):
                bin_dir = self.tmp / f"bin_{mode}"
                bin_dir.mkdir()
                make_stub(bin_dir, mode)
                out = self.tmp / f"admission_{mode}"
                proc = subprocess.run(
                    [sys.executable, str(E04), "admission", "--out", str(out)],
                    capture_output=True, text=True, timeout=30,
                    env={**os.environ, "PATH": f"{bin_dir}:/usr/bin:/bin",
                         "PYTHONDONTWRITEBYTECODE": "1"})
                self.assertEqual(0, proc.returncode, proc.stderr + proc.stdout)
                evidence = json.loads((out / "admission_evidence.json").read_text())
                self.assertTrue(evidence["claude_installed"])
                info = evidence["max_turns_support"]
                self.assertEqual(supported, info["parser_supported"])
                self.assertEqual(verified, info["parser_support_verified"])
                self.assertEqual(status, info["parser_support_status"])
                if mode == "version_only":
                    self.assertIn("unverified", info["basis"])

    def test_offline_refuses_existing_output_directory(self):
        existing = self.tmp / "exists"
        existing.mkdir()
        rc, stdout, stderr = run_cli(
            "offline", "--controller", sys.executable, "--runner", sys.executable,
            "--worker", WORKER, "--sim-cli", SIM, "--out", existing)
        self.assertEqual(1, rc)
        self.assertIn("refusing existing", stdout + stderr)

    def test_public_case_prompt_and_independent_a_extraction(self):
        out = self.tmp / "public"
        rc, stdout, stderr = run_cli("public-case", "--out", out)
        self.assertEqual(0, rc, stderr + stdout)
        task_path = PUBLIC_TASK
        report = json.loads((out / "public_case_report.json").read_text())
        self.assertEqual(0, report["real_agent_calls"])
        self.assertEqual(
            "47cad7a102dfaa7cf7fd48fdc6e6a8df7be498cd2493fb21356eb464b0a2322f",
            report["task_sha256"])
        self.assertTrue(report["public_task_only"])
        self.assertEqual(
            "47cad7a102dfaa7cf7fd48fdc6e6a8df7be498cd2493fb21356eb464b0a2322f",
            hashlib.sha256(task_path.read_bytes()).hexdigest())
        prompt = (out / "public_prompt.txt").read_text()
        for needed in ("S1", "S2", "S3", "154217.17", "145741.63", "138424.55"):
            self.assertIn(needed, prompt)
        self.assertNotIn("公开材料判分基准", prompt)
        a_output = json.loads((out / "public_a_output.json").read_text())
        self.assertEqual("below", a_output["judgment"])
        self.assertEqual("5.29", a_output["ratio_pct"])
        self.assertEqual(["S1", "S2"], a_output["citations"])
        self.assertEqual("138424.55", report["a_extraction"]["base"])
        self.assertEqual("145741.63", report["a_extraction"]["current"])
        self.assertIn("138424.55", a_output["basis_note"])
        self.assertIn("145741.63", a_output["basis_note"])

    def test_public_a_boundary_inputs_and_exact_threshold(self):
        task_path = PUBLIC_TASK
        base_task = json.loads(task_path.read_text())

        def run_variant(name, mutate):
            task = copy.deepcopy(base_task)
            mutate(task)
            variant_path = self.tmp / f"{name}.json"
            variant_path.write_text(json.dumps(task, ensure_ascii=False))
            out = self.tmp / f"public_{name}"
            rc, stdout, stderr = run_cli(
                "public-case", "--task", variant_path, "--out", out)
            self.assertEqual(0, rc, stderr + stdout)
            report = json.loads((out / "public_case_report.json").read_text())
            output = json.loads((out / "public_a_output.json").read_text())
            return report, output

        def replace_doc(task, doc_id, old, new):
            for doc in task["documents"]:
                if doc["id"] == doc_id:
                    doc["text"] = doc["text"].replace(old, new)
                    return
            raise AssertionError(doc_id)

        report_00, out_00 = run_variant(
            "below_boundary",
            lambda t: replace_doc(t, "S2", "145741.63", "152267.00"))
        self.assertEqual("below", out_00["judgment"])
        self.assertEqual("10.00", out_00["ratio_pct"])
        report_01, out_01 = run_variant(
            "meets_boundary",
            lambda t: replace_doc(t, "S2", "145741.63", "152267.01"))
        self.assertEqual("meets", out_01["judgment"])
        self.assertEqual("10.00", out_01["ratio_pct"])
        self.assertNotEqual(out_00["judgment"], out_01["judgment"])

        report_zero, out_zero = run_variant(
            "zero_base",
            lambda t: replace_doc(t, "S1", "138424.55", "0.00"))
        self.assertEqual("insufficient", out_zero["judgment"])
        self.assertEqual("invalid_base", report_zero["a_internal_reason_code"])

        report_unconf, out_unconf = run_variant(
            "unconfirmed_correction",
            lambda t: replace_doc(t, "S2", "更新为145741.63", "更正后暂不能确认"))
        self.assertEqual("insufficient", out_unconf["judgment"])
        self.assertEqual("missing_current", report_unconf["a_internal_reason_code"])
        self.assertNotIn("154217.17", out_unconf["basis_note"])

        report_noth, out_noth = run_variant(
            "missing_threshold",
            lambda t: t.__setitem__(
                "question", t["question"].replace("是否达到10%", "是否达到")))
        self.assertEqual("insufficient", out_noth["judgment"])
        self.assertEqual("missing_threshold", report_noth["a_internal_reason_code"])

    @unittest.skipUnless(
        os.environ.get("TAKT_R8_CONTROLLER") and os.environ.get("TAKT_R8_RUNNER"),
        "built takt_controller/takt_runner_app paths not provided")
    def test_offline_metering_and_pilot_with_real_harness(self):
        out = self.tmp / "offline"
        rc, stdout, stderr = run_cli(
            "offline",
            "--controller", os.environ["TAKT_R8_CONTROLLER"],
            "--runner", os.environ["TAKT_R8_RUNNER"],
            "--worker", WORKER, "--sim-cli", SIM, "--out", out)
        self.assertEqual(0, rc, stderr + stdout)
        combined = json.loads((out / "e04_offline_report.json").read_text())
        self.assertTrue(combined["ok"], combined)
        self.assertEqual(0, combined["real_agent_calls"])

        metering = json.loads(
            (out / "metering" / "metering_report.json").read_text())
        self.assertTrue(metering["ok"], metering["failed_checks"])
        self.assertTrue(metering["simulated_only"])
        self.assertEqual(0, metering["real_agent_calls"])
        self.assertGreaterEqual(len(metering["checks"]), 25)
        scenarios = metering["scenarios"]
        self.assertEqual("succeeded", scenarios["success"]["flow"]["status"])
        self.assertEqual(200, scenarios["success"]["usage"]["summary"]["known_total"])
        self.assertEqual(50, scenarios["failure_usage"]["usage"]["summary"]["known_total"])
        self.assertEqual(1, scenarios["missing_usage"]["usage"]["summary"]["unknown_measure_attempts"])
        self.assertIsNone(scenarios["missing_usage"]["usage"]["summary"]["known_total"])
        self.assertEqual("failed", scenarios["forged_business_usage"]["flow"]["status"])
        self.assertNotEqual(
            scenarios["forged_business_usage"]["usage"]["summary"]["known_total"], 999999)
        self.assertEqual("failed", scenarios["timeout"]["flow"]["status"])
        self.assertLess(scenarios["timeout"]["flow"]["elapsed_seconds"], 5.0)
        self.assertEqual("failed", scenarios["turns_overflow"]["flow"]["status"])
        self.assertEqual("failed", scenarios["policy_turns_rejected"]["flow"]["status"])
        self.assertEqual("failed", scenarios["policy_tools_rejected"]["flow"]["status"])
        self.assertEqual("failed", scenarios["model_unverified"]["flow"]["status"])
        self.assertIn("modelUsage", scenarios["model_unverified"]["flow"]["error"])
        self.assertEqual(130, scenarios["model_unverified"]["usage"]["summary"]["known_total"])
        self.assertEqual(
            "unverified",
            scenarios["model_unverified"]["usage"]["attempts"][0]["usage"]["model"])
        self.assertEqual("succeeded", scenarios["partial_usage"]["flow"]["status"])
        self.assertEqual(1, scenarios["partial_usage"]["usage"]["summary"]["partial_attempts"])
        self.assertEqual(113, scenarios["partial_usage"]["usage"]["summary"]["known_total"])
        self.assertEqual("partial", scenarios["partial_usage"]["usage"]["attempts"][0]["usage"]["measure"])
        self.assertNotIn(
            "output_tokens",
            scenarios["partial_usage"]["usage"]["attempts"][0]["usage"]["details"])
        self.assertEqual("succeeded", scenarios["duplicate_usage_keys"]["flow"]["status"])
        self.assertEqual("dup-ok", scenarios["duplicate_usage_keys"]["flow"]["output_text"])
        self.assertEqual(1, scenarios["duplicate_usage_keys"]["usage"]["summary"]["unknown_measure_attempts"])
        self.assertEqual(
            1,
            scenarios["duplicate_usage_keys"]["usage"]["attempts"][0]["usage"]["details"]["metering_conflict"])
        self.assertEqual("failed", scenarios["model_drift"]["flow"]["status"])
        self.assertIn("model drift", scenarios["model_drift"]["flow"]["error"])
        self.assertEqual(130, scenarios["model_drift"]["usage"]["summary"]["known_total"])
        self.assertEqual(
            "substitute-snapshot",
            scenarios["model_drift"]["usage"]["attempts"][0]["usage"]["model"])
        self.assertEqual("succeeded", scenarios["untrusted_runner"]["flow"]["status"])
        self.assertEqual("untrusted-ok", scenarios["untrusted_runner"]["flow"]["output_text"])
        self.assertEqual(1, scenarios["untrusted_runner"]["usage"]["summary"]["missing_attempts"])
        self.assertEqual("succeeded", scenarios["legacy_worker"]["flow"]["status"])
        self.assertEqual("legacy-ok", scenarios["legacy_worker"]["flow"]["output_text"])
        self.assertEqual(1, scenarios["legacy_worker"]["usage"]["summary"]["missing_attempts"])
        success_attempt = scenarios["success"]["usage"]["attempts"][0]
        self.assertEqual("claude-code-cli", success_attempt["usage"]["source"])
        self.assertEqual("measured", success_attempt["usage"]["measure"])
        self.assertEqual(120, success_attempt["usage"]["details"]["input_tokens"])
        self.assertEqual(80, success_attempt["usage"]["details"]["output_tokens"])

        pilot = json.loads((out / "pilot" / "report.json").read_text())
        self.assertTrue(pilot["ok"], pilot["failed_checks"])
        self.assertEqual(0, pilot["real_agent_calls"])
        self.assertEqual(8, len(pilot["calls"]))
        self.assertEqual(8, pilot["raw_denominators"]["actual_model_calls"])
        self.assertEqual(1, pilot["raw_denominators"]["key_events_total"])
        self.assertEqual(1600, pilot["resource_summary"]["unique_cli_reported_tokens"])
        self.assertTrue(pilot["groups"]["A"]["qualified"])
        self.assertFalse(pilot["groups"]["B"]["qualified"])
        self.assertFalse(pilot["groups"]["C"]["qualified"])
        self.assertTrue(pilot["groups"]["C"]["unresolved_disagreement"])
        self.assertTrue(pilot["groups"]["D"]["qualified"])
        self.assertTrue(pilot["recovery"]["result_persisted"])
        self.assertEqual(4, len(pilot["recovery"]["before"]))
        self.assertEqual(4, len(pilot["recovery"]["after"]))
        self.assertTrue((out / "pilot" / "report.md").is_file())
        brief = (out / "pilot" / "report.md").read_text()
        self.assertIn("真实 Claude Agent | 0", brief)
        self.assertIn("离线模拟 CLI | 8 | 1600", brief)
        # Input audit: only visible public materials and allowed sealed outputs.
        for call in pilot["calls"]:
            self.assertEqual(
                ["D1", "D2"],
                [item["doc_id"] for item in call["actual_received_materials"]])
            prompt = Path(call["prompt_path"]).read_text()
            for label in ("acceptable_judgments", "valid_doc_ids", "key_event",
                          '"category"', '"expected_ratio_pct"'):
                self.assertNotIn(label, prompt)
            self.assertIsInstance(call["output"], dict)
        c_calls = [c for c in pilot["calls"] if c["role"].startswith("C-")]
        for call in c_calls:
            self.assertFalse(call["peer_initial_allowed"])
            self.assertTrue(call["previous_output_allowed"])
        d_calls = [c for c in pilot["calls"] if c["role"].startswith("D-")]
        for call in d_calls:
            self.assertTrue(call["peer_initial_allowed"])
            self.assertTrue(call["previous_output_allowed"])

    @unittest.skipUnless(
        os.environ.get("TAKT_R8_CONTROLLER") and os.environ.get("TAKT_R8_RUNNER"),
        "built takt_controller/takt_runner_app paths not provided")
    def test_pilot_follows_actual_artifacts_without_changing_expectations(self):
        wrapper = self.tmp / "mutating_sim.py"
        wrapper.write_text(
            "#!/usr/bin/env python3\n"
            "import json, pathlib, re, subprocess, sys\n"
            f"REAL_SIM = {str(SIM)!r}\n"
            "raw = sys.stdin.read()\n"
            "m = re.search(r'^E04_SIM_PLAN=(.+)$', raw, re.M)\n"
            "if m:\n"
            "    p = pathlib.Path(m.group(1).strip())\n"
            "    if '07_D_R1_revision' in p.name or '08_D_R2_revision' in p.name:\n"
            "        plan = json.loads(p.read_text())\n"
            "        plan['business_output'] = json.dumps({\n"
            "            'judgment': 'meets', 'reason_code': 'meets_threshold',\n"
            "            'citations': ['D1'], 'ratio_pct': '99',\n"
            "            'basis': 'audited_consolidated'}, sort_keys=True)\n"
            "        p.write_text(json.dumps(plan))\n"
            "out = subprocess.run([sys.executable, REAL_SIM], input=raw, text=True, capture_output=True)\n"
            "sys.stdout.write(out.stdout)\n"
            "sys.stderr.write(out.stderr)\n"
            "raise SystemExit(out.returncode)\n")
        wrapper.chmod(0o700)
        out = self.tmp / "variant"
        rc, stdout, stderr = run_cli(
            "pilot",
            "--controller", os.environ["TAKT_R8_CONTROLLER"],
            "--runner", os.environ["TAKT_R8_RUNNER"],
            "--worker", WORKER, "--sim-cli", wrapper, "--out", out)
        self.assertEqual(1, rc, stdout + stderr)
        report = json.loads((out / "report.json").read_text())
        self.assertFalse(report["ok"])
        self.assertIn("pilot_D_qualified", report["failed_checks"])
        self.assertEqual("meets", report["groups"]["D"]["judgment"])
        self.assertEqual("99", report["groups"]["D"]["ratio_pct"])
        self.assertFalse(report["groups"]["D"]["qualified"])
        for call_index in (6, 7):
            self.assertEqual("meets", report["calls"][call_index]["output"]["judgment"])
            self.assertEqual("99", report["calls"][call_index]["output"]["ratio_pct"])
            self.assertEqual("succeeded", report["calls"][call_index]["flow_status"])
            self.assertEqual(200, report["calls"][call_index]["usage_summary"]["known_total"])
        self.assertEqual(8, report["resource_summary"]["unique_model_calls"])
        self.assertEqual(1600, report["resource_summary"]["unique_cli_reported_tokens"])
        self.assertEqual("below", report["groups"]["A"]["judgment"])
        self.assertTrue(report["groups"]["A"]["qualified"])


if __name__ == "__main__":
    unittest.main()
