import copy
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from fractions import Fraction
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import e03


def run_cli(*args):
    proc = subprocess.run([sys.executable, str(ROOT / "e03.py"), *map(str, args)],
                          capture_output=True, text=True, timeout=120)
    return proc.returncode, proc.stdout, proc.stderr


class E03ExperimentTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="e03-test-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_pack_structure_and_answers(self):
        info = e03.validate_pack(ROOT / "sample_pack")
        self.assertGreaterEqual(info["task_count"], 20)
        tasks = info["tasks_obj"]["tasks"]
        self.assertEqual(len({t["event_id"] for t in tasks}), len(tasks))
        categories = {}
        for tid, answer in info["answers"]["tasks"].items():
            categories[answer["category"]] = categories.get(answer["category"], 0) + 1
        self.assertEqual(len(categories), 5)
        for count in categories.values():
            self.assertGreaterEqual(count, 4)
        public = json.dumps(info["tasks_obj"], ensure_ascii=False)
        for forbidden in ("acceptable_judgments", "key_event", "valid_doc_ids"):
            self.assertNotIn(forbidden, public)

    def test_run_does_not_need_answers_and_saves_public_deliveries(self):
        pack = self.tmp / "public_pack"
        pack.mkdir()
        shutil.copy(ROOT / "sample_pack" / "tasks.json", pack / "tasks.json")
        shutil.copy(ROOT / "sample_pack" / "config.json", pack / "config.json")
        run_dir = self.tmp / "run"
        rc, out, err = run_cli("run", "--pack", pack, "--out", run_dir)
        self.assertEqual(rc, 0, err + out)
        manifest = json.loads((run_dir / "run_manifest.json").read_text())
        self.assertFalse(manifest["answers_read"])
        self.assertEqual(manifest["task_count"], 25)
        inputs = list((run_dir / "deliveries").rglob("*.json"))
        self.assertTrue(inputs)
        forbidden = {"category", "key_event", "no_change", "acceptable_judgments",
                     "answer", "expected_judgment", "stratum", "grade"}
        e004_seen = False
        for path in inputs:
            obj = json.loads(path.read_text())
            delivery = obj["delivery"]
            self.assertFalse(forbidden & set(delivery.keys()))
            self.assertFalse(forbidden & set(obj.keys()))
            for material in delivery["materials"]:
                self.assertLessEqual(material["available_at_ms"], delivery["as_of_ms"])
                self.assertFalse(forbidden & set(material.keys()))
            if delivery["task_id"] == "E004":
                e004_seen = True
                self.assertFalse(any(m["doc_id"] == "D2" for m in delivery["materials"]))
        self.assertTrue(e004_seen)

    def test_solver_uses_material_semantics_not_ids_or_order(self):
        tasks = json.loads((ROOT / "sample_pack" / "tasks.json").read_text())["tasks"]
        task = next(t for t in tasks if t["task_id"] == "E023")
        base_output = e03.solve_delivery(e03.build_delivery(task), {})
        self.assertEqual(base_output["judgment"], "meets")
        renamed = copy.deepcopy(task)
        renamed["task_id"] = "RENAMED-TASK"
        renamed["event_id"] = "RENAMED-EVENT"
        for material in renamed["materials"]:
            material["material_id"] = "X-" + material["material_id"]
            material["doc_id"] = "X-" + material["doc_id"]
        renamed["materials"].reverse()
        out2 = e03.solve_delivery(e03.build_delivery(renamed), {})
        self.assertEqual(out2["judgment"], base_output["judgment"])
        self.assertEqual(out2["ratio_pct"], base_output["ratio_pct"])
        self.assertEqual(out2["citations"], ["X-D1"])
        changed = copy.deepcopy(task)
        changed["materials"][0]["values"]["current"] = "119"
        out3 = e03.solve_delivery(e03.build_delivery(changed), {})
        self.assertEqual(out3["judgment"], "below")
        self.assertEqual(out3["ratio_pct"], "19")

    def test_evidence_requirements_reject_future_or_replaced_citations(self):
        answers = json.loads((ROOT / "sample_pack" / "answers.json").read_text())
        tasks = json.loads((ROOT / "sample_pack" / "tasks.json").read_text())["tasks"]
        task = next(t for t in tasks if t["task_id"] == "E004")
        delivery = e03.build_delivery(task)
        answer = answers["tasks"]["E004"]
        good = {"judgment": "below", "reason_code": "below_threshold",
                "citations": ["D1"], "ratio_pct": "8"}
        ok, reasons, _ = e03.qualify_output(good, answer, delivery)
        self.assertTrue(ok, reasons)
        bad = dict(good)
        bad["citations"] = ["D2"]
        ok, reasons, _ = e03.qualify_output(bad, answer, delivery)
        self.assertFalse(ok)
        self.assertIn("invalid_citation", reasons)

    def test_run_score_replay_and_rescore_are_decoupled(self):
        run_dir = self.tmp / "run"
        score_dir = self.tmp / "score"
        replay_dir = self.tmp / "replay"
        rc, out, err = run_cli("run", "--pack", ROOT / "sample_pack", "--out", run_dir)
        self.assertEqual(rc, 0, err + out)
        rc, out, err = run_cli("score", "--run", run_dir,
                               "--answers", ROOT / "sample_pack" / "answers.json",
                               "--out", score_dir)
        self.assertEqual(rc, 0, err + out)
        scores = json.loads((score_dir / "scores.json").read_text())
        report = json.loads((score_dir / "report.json").read_text())
        self.assertEqual(report["tasks_total"], 25)
        self.assertEqual(report["key_events_total"], 15)
        self.assertEqual(report["groups"]["A"]["qualified_on_time"], 25)
        self.assertEqual(scores["groups"]["B"]["key_event_miss_rate"], "0.0666666666")
        self.assertEqual(scores["groups"]["B"]["key_event_miss_rate_fraction"], "1/15")
        self.assertTrue((score_dir / "report.md").is_file())
        trajectory_hash = e03.sha256_file(run_dir / "trajectories.jsonl")
        delivery_hash = e03.sha256_file(run_dir / "run_manifest.json")
        rc, out, err = run_cli("replay", "--run", run_dir, "--out", replay_dir)
        self.assertEqual(rc, 0, err + out)
        self.assertTrue(json.loads((replay_dir / "replay_report.json").read_text())["ok"])
        old_answers = json.loads((ROOT / "sample_pack" / "answers.json").read_text())
        changed = copy.deepcopy(old_answers)
        changed["tasks"]["E001"]["acceptable_judgments"] = ["below"]
        changed["tasks"]["E001"]["acceptable_reason_codes"] = ["below_threshold"]
        changed_path = self.tmp / "changed_answers.json"
        changed_path.write_text(json.dumps(changed))
        score2 = self.tmp / "score_changed"
        rc, out, err = run_cli("score", "--run", run_dir, "--answers", changed_path, "--out", score2)
        self.assertEqual(rc, 0, err + out)
        scores2 = json.loads((score2 / "scores.json").read_text())
        self.assertNotEqual(scores["groups"]["A"]["qualified_on_time"],
                            scores2["groups"]["A"]["qualified_on_time"])
        self.assertEqual(trajectory_hash, e03.sha256_file(run_dir / "trajectories.jsonl"))
        self.assertEqual(delivery_hash, e03.sha256_file(run_dir / "run_manifest.json"))
        rows = e03.read_jsonl(run_dir / "trajectories.jsonl")
        by_key = {(r["task_id"], r["group"], r["worker_id"], r["step"]): r for r in rows}
        for tid in scores["groups"]["A"]["task_results"]:
            self.assertEqual(by_key[(tid, "C", "C-R1", "initial")]["output"],
                             by_key[(tid, "D", "D-R1", "initial")]["output"])
            self.assertEqual(by_key[(tid, "C", "C-R2", "initial")]["output"],
                             by_key[(tid, "D", "D-R2", "initial")]["output"])
        for group, detail in scores["groups"].items():
            qualified = sum(1 for t in detail["task_results"].values() if t["qualified"])
            self.assertEqual(qualified, detail["qualified_on_time"])
            self.assertEqual(len(detail["task_results"]), 25)
        for name, pair in scores["pairwise"].items():
            self.assertEqual(sum(pair["counts"].values()), 25)
            self.assertEqual(pair["counts"]["improvement"], len(pair["improvement"]))

    def test_fault_pack_checks_separate_from_main(self):
        out_dir = self.tmp / "faults"
        rc, out, err = run_cli("fault-tests", "--out", out_dir)
        self.assertEqual(rc, 0, err + out)
        result = json.loads((out_dir / "fault_results.json").read_text())
        self.assertTrue(result["ok"])
        self.assertEqual(len(result["checks"]), 22)
        self.assertEqual(len(result["empty_checks"]), 6)

    def test_tampered_input_is_detected_by_replay_and_score(self):
        run_dir = self.tmp / "run"
        rc, out, err = run_cli("run", "--pack", ROOT / "sample_pack", "--out", run_dir)
        self.assertEqual(rc, 0, err + out)
        copied = self.tmp / "run_tampered"
        shutil.copytree(run_dir, copied)
        target = copied / "deliveries" / "A" / "E004" / "A-program_initial.json"
        obj = json.loads(target.read_text())
        obj["delivery"]["materials"].append({
            "material_id": "FAKE", "doc_id": "FAKE", "doc_type": "original",
            "source_id": "SX", "published_at_ms": 1, "available_at_ms": 1,
            "values": {"base": "100", "current": "125", "basis": "audited_consolidated"}})
        target.write_text(json.dumps(obj))
        replay_dir = self.tmp / "replay_tampered"
        rc, out, err = run_cli("replay", "--run", copied, "--out", replay_dir)
        self.assertNotEqual(rc, 0)
        self.assertFalse(json.loads((replay_dir / "replay_report.json").read_text())["ok"])
        score_dir = self.tmp / "score_tampered"
        rc, out, err = run_cli("score", "--run", copied,
                               "--answers", ROOT / "sample_pack" / "answers.json",
                               "--out", score_dir)
        self.assertEqual(rc, 0, err + out)
        scores = json.loads((score_dir / "scores.json").read_text())
        self.assertFalse(scores["groups"]["A"]["task_results"]["E004"]["qualified"])
        self.assertIn("input_integrity:A-program:initial",
                      scores["groups"]["A"]["task_results"]["E004"]["reasons"])

    @unittest.skipUnless(os.environ.get("TAKT_CONTINUITY_BIN"), "continuity binary not provided")
    def test_r6_handoff_public_cost_command(self):
        root = self.tmp / "r6_root"
        out = self.tmp / "r6_out"
        rc, stdout, stderr = run_cli("r6-handoff", "--continuity-bin",
                                     os.environ["TAKT_CONTINUITY_BIN"],
                                     "--root", root, "--out", out)
        self.assertEqual(rc, 0, stderr + stdout)
        data = json.loads((out / "r6_handoff.json").read_text())
        self.assertEqual(data["h_norev"]["known_total"], 1200)
        self.assertEqual(data["w19"]["known_total"], 1600)
        self.assertEqual(data["increment"]["sim_tokens"], 400)
        self.assertEqual(data["w19"]["handoff_status"], "fulfilled")

    def test_missing_row_and_cd_initial_mismatch_are_detected_and_denominator_kept(self):
        run_dir = self.tmp / "run"
        rc, out, err = run_cli("run", "--pack", ROOT / "sample_pack", "--out", run_dir)
        self.assertEqual(rc, 0, err + out)
        # Remove one A initial row: denominator stays 25/15, task is unjudged.
        missing = self.tmp / "run_missing"
        shutil.copytree(run_dir, missing)
        rows = [json.loads(line) for line in (missing / "trajectories.jsonl").read_text().splitlines() if line]
        rows = [r for r in rows if not (r["task_id"] == "E001" and r["group"] == "A")]
        (missing / "trajectories.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
        score_dir = self.tmp / "score_missing"
        rc, out, err = run_cli("score", "--run", missing,
                               "--answers", ROOT / "sample_pack" / "answers.json",
                               "--out", score_dir)
        self.assertEqual(rc, 0, err + out)
        scores = json.loads((score_dir / "scores.json").read_text())
        self.assertEqual(scores["tasks_total"], 25)
        self.assertEqual(scores["key_events_total"], 15)
        detail = scores["groups"]["A"]["task_results"]["E001"]
        self.assertFalse(detail["qualified"])
        self.assertFalse(detail["judgeable"])
        self.assertIn("missing_step:A-program:initial", detail["reasons"])
        # Contaminate D-R1 initial on E001: C/D initial mismatch is identified.
        contaminated = self.tmp / "run_contaminated"
        shutil.copytree(run_dir, contaminated)
        rows = [json.loads(line) for line in (contaminated / "trajectories.jsonl").read_text().splitlines() if line]
        for row in rows:
            if row["task_id"] == "E001" and row["group"] == "D" and row["worker_id"] == "D-R1" and row["step"] == "initial":
                row["output"]["judgment"] = "below"
                row["output"]["reason_code"] = "below_threshold"
                row["output"]["ratio_pct"] = "8"
        (contaminated / "trajectories.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
        score2 = self.tmp / "score_contaminated"
        rc, out, err = run_cli("score", "--run", contaminated,
                               "--answers", ROOT / "sample_pack" / "answers.json",
                               "--out", score2)
        self.assertEqual(rc, 0, err + out)
        scores2 = json.loads((score2 / "scores.json").read_text())
        self.assertIn("E001", scores2["c_d_initial_snapshot_mismatches"])
        self.assertIn("c_d_initial_snapshot_mismatch",
                      scores2["groups"]["C"]["task_results"]["E001"]["reasons"])
        # Delivery public check rejects future materials and label fields.
        ok, reason = e03._delivery_public_check({
            "task_id": "T", "event_id": "E", "as_of_ms": 10,
            "materials": [{"material_id": "M", "doc_id": "D", "available_at_ms": 11}]})
        self.assertFalse(ok)
        self.assertEqual(reason, "future_material_delivered")


    def _make_mini_pack(self, ids, groups=None):
        pack = self.tmp / ("mini_pack_" + "_".join(ids) + "_" + "".join(groups or []))
        if pack.exists():
            return pack
        pack.mkdir(parents=True)
        tasks = json.loads((ROOT / "sample_pack" / "tasks.json").read_text())
        answers = json.loads((ROOT / "sample_pack" / "answers.json").read_text())
        config = json.loads((ROOT / "sample_pack" / "config.json").read_text())
        tasks["pack_id"] = "e03_mini"
        tasks["tasks"] = [copy.deepcopy(t) for t in tasks["tasks"] if t["task_id"] in ids]
        answers["pack_id"] = "e03_mini"
        answers["tasks"] = {k: answers["tasks"][k] for k in ids}
        if groups is not None:
            config["groups"] = list(groups)
        (pack / "tasks.json").write_text(json.dumps(tasks))
        (pack / "answers.json").write_text(json.dumps(answers))
        (pack / "config.json").write_text(json.dumps(config))
        return pack

    def _mutate_run_input(self, run_dir, task_id, group, worker_id, step, fn):
        rows = [json.loads(line) for line in (run_dir / "trajectories.jsonl").read_text().splitlines()
                if line.strip()]
        target = None
        for row in rows:
            if (row.get("task_id") == task_id and row.get("group") == group
                    and row.get("worker_id") == worker_id and row.get("step") == step):
                target = row
                break
        self.assertIsNotNone(target, f"row not found: {task_id}/{group}/{worker_id}/{step}")
        path = run_dir / target["input_path"]
        obj = json.loads(path.read_text())
        fn(obj)
        path.write_text(json.dumps(obj))
        target["input_sha256"] = e03.sha256_file(path)
        (run_dir / "trajectories.jsonl").write_text(
            "\n".join(json.dumps(r) for r in rows) + "\n")

    def test_p1_revision_consumes_peer_and_self_input_traceably(self):
        config = json.loads((ROOT / "sample_pack" / "config.json").read_text())
        tasks = json.loads((ROOT / "sample_pack" / "tasks.json").read_text())["tasks"]
        policies = config["worker_policies"]
        self.assertEqual(policies["C"]["reviewers"]["C-R1"]["self_check"],
                         policies["D"]["reviewers"]["D-R1"]["revision"])
        self.assertEqual(policies["C"]["reviewers"]["C-R2"]["self_check"],
                         policies["D"]["reviewers"]["D-R2"]["revision"])
        task = next(t for t in tasks if t["task_id"] == "E005")
        delivery = e03.build_delivery(task)
        r1_initial = e03.solve_delivery(delivery, policies["D"]["reviewers"]["D-R1"]["initial"])
        r2_initial = e03.solve_delivery(delivery, policies["D"]["reviewers"]["D-R2"]["initial"])
        self.assertEqual(r1_initial["judgment"], "below")
        c_rev = e03.revise_delivery(delivery, r1_initial, None,
                                    policies["C"]["reviewers"]["C-R1"]["self_check"])
        d_no_peer = e03.revise_delivery(delivery, r1_initial, None,
                                        policies["D"]["reviewers"]["D-R1"]["revision"])
        d_empty_peer = e03.revise_delivery(delivery, r1_initial, {},
                                           policies["D"]["reviewers"]["D-R1"]["revision"])
        self.assertEqual(c_rev, d_no_peer)
        self.assertEqual(c_rev, d_empty_peer)
        self.assertEqual(c_rev["judgment"], "below")
        d_with_peer = e03.revise_delivery(delivery, r1_initial, r2_initial,
                                          policies["D"]["reviewers"]["D-R1"]["revision"])
        self.assertEqual(d_with_peer["judgment"], "meets")
        self.assertIn("D2", d_with_peer["citations"])
        self.assertNotEqual(d_with_peer, c_rev)
        fictional_peer = copy.deepcopy(r2_initial)
        fictional_peer["citations"] = ["DOC-NOT-DELIVERED"]
        d_fiction = e03.revise_delivery(delivery, r1_initial, fictional_peer,
                                        policies["D"]["reviewers"]["D-R1"]["revision"])
        self.assertEqual(d_fiction, c_rev)
        # An irrelevant visible side_info citation does not trigger an upgrade.
        side_task = {
            "task_id": "T-SIDE", "event_id": "E-SIDE", "as_of_ms": 10000,
            "basis": "audited_consolidated", "threshold_pct": "20",
            "existing_judgment": "below",
            "materials": [
                {"material_id": "M1", "doc_id": "D1", "doc_type": "original",
                 "source_id": "S1", "published_at_ms": 1000, "available_at_ms": 1000,
                 "values": {"base": "100", "current": "108", "basis": "audited_consolidated"}},
                {"material_id": "M2", "doc_id": "S1", "doc_type": "side_info",
                 "source_id": "S2", "published_at_ms": 1000, "available_at_ms": 1000,
                 "values": {"note": "unrelated commentary"}},
            ],
        }
        side_delivery = e03.build_delivery(side_task)
        side_initial = e03.solve_delivery(side_delivery, policies["D"]["reviewers"]["D-R1"]["initial"])
        side_peer = copy.deepcopy(side_initial)
        side_peer["citations"] = ["S1"]
        side_rev = e03.revise_delivery(side_delivery, side_initial, side_peer,
                                       policies["D"]["reviewers"]["D-R1"]["revision"])
        self.assertEqual(side_rev["judgment"], "below")
        self.assertEqual(side_rev["citations"], ["D1"])
        # B self-check consumes previous_output citations as actual input.
        b_initial = e03.solve_delivery(delivery, policies["B"]["initial"])
        b_self = e03.revise_delivery(delivery, b_initial, None, policies["B"]["self_check"])
        self.assertEqual(b_self["judgment"], "below")
        b_changed_previous = copy.deepcopy(b_initial)
        b_changed_previous["citations"] = ["D1", "D2"]
        b_self_changed = e03.revise_delivery(delivery, b_changed_previous, None,
                                             policies["B"]["self_check"])
        self.assertEqual(b_self_changed["judgment"], "meets")
        self.assertIn("D2", b_self_changed["citations"])
        # Removing peer_initial on every D input makes D revision equal C self-check.
        for sample_task in tasks:
            dlv = e03.build_delivery(sample_task)
            for idx in ("R1", "R2"):
                initial = e03.solve_delivery(dlv, policies["D"]["reviewers"][f"D-{idx}"]["initial"])
                c_self = e03.revise_delivery(dlv, initial, None,
                                             policies["C"]["reviewers"][f"C-{idx}"]["self_check"])
                d_no_peer = e03.revise_delivery(dlv, initial, None,
                                                policies["D"]["reviewers"][f"D-{idx}"]["revision"])
                self.assertEqual(c_self, d_no_peer, f"{sample_task['task_id']}/{idx}")

    def test_p2_split_original_facts_and_field_correction(self):
        base_task = {"task_id": "T1", "event_id": "EV1", "as_of_ms": 10000,
                     "basis": "audited_consolidated", "threshold_pct": "20",
                     "existing_judgment": "below", "materials": []}

        def mat(mid, doc, kind, values, available=4000, supersedes=None):
            item = {"material_id": mid, "doc_id": doc, "doc_type": kind,
                    "source_id": mid, "published_at_ms": available,
                    "available_at_ms": available, "values": values}
            if supersedes:
                item["supersedes"] = supersedes
            return item

        policy = {"fresh_slack_ms": 0, "trace_reposts": True,
                  "detect_conflicts": True, "apply_corrections": True}
        split = copy.deepcopy(base_task)
        split["materials"] = [
            mat("M1", "D1", "original", {"base": "100", "basis": "audited_consolidated"}),
            mat("M2", "D2", "original", {"current": "125", "basis": "audited_consolidated"}),
            mat("M3", "D3", "correction", {"current": "108"}, supersedes="D2"),
        ]
        out = e03.solve_delivery(e03.build_delivery(split), policy)
        self.assertEqual(out["judgment"], "below")
        self.assertEqual(out["ratio_pct"], "8")
        self.assertEqual(out["citations"], ["D1", "D2", "D3"])
        combined = copy.deepcopy(base_task)
        combined["materials"] = [
            mat("M1", "D1", "original", {"base": "100", "current": "125",
                                          "basis": "audited_consolidated"}),
            mat("M2", "D2", "correction", {"current": "108"}, supersedes="D1"),
        ]
        out2 = e03.solve_delivery(e03.build_delivery(combined), policy)
        self.assertEqual(out2["judgment"], "below")
        self.assertEqual(out2["ratio_pct"], "8")
        self.assertEqual(out2["citations"], ["D1", "D2"])
        conflict = copy.deepcopy(base_task)
        conflict["materials"] = [
            mat("M1", "D1", "original", {"base": "100", "current": "125",
                                          "basis": "audited_consolidated"}),
            mat("M2", "D2", "original", {"base": "100", "current": "140",
                                          "basis": "audited_consolidated"}),
        ]
        out3 = e03.solve_delivery(e03.build_delivery(conflict), policy)
        self.assertEqual(out3["reason_code"], "conflicting_originals")
        self.assertEqual(out3["citations"], ["D1", "D2"])
        mismatched = copy.deepcopy(base_task)
        mismatched["materials"] = [
            mat("M1", "D1", "original", {"base": "100", "basis": "audited_consolidated"}),
            mat("M2", "D2", "original", {"current": "125", "basis": "management_adjusted"}),
        ]
        out4 = e03.solve_delivery(e03.build_delivery(mismatched), policy)
        self.assertEqual(out4["judgment"], "insufficient")
        self.assertIn("D2", out4["citations"])
        # Scoring distinguishes correction lineage from using only the superseded value.
        answer = {"acceptable_judgments": ["below"],
                  "acceptable_reason_codes": ["below_threshold"],
                  "expected_ratio_pct": "8", "valid_doc_ids": ["D1", "D2", "D3"],
                  "required_citation_all": ["D3"]}
        split_delivery = e03.build_delivery(split)
        ok, reasons, _ = e03.qualify_output(out, answer, split_delivery)
        self.assertTrue(ok, reasons)
        lineage_only = dict(out)
        lineage_only["citations"] = ["D1", "D2"]
        ok, reasons, _ = e03.qualify_output(lineage_only, answer, split_delivery)
        self.assertFalse(ok)
        self.assertIn("missing_required_citation", reasons)
        invalidated = dict(out)
        invalidated["judgment"] = "meets"
        invalidated["reason_code"] = "meets_threshold"
        invalidated["ratio_pct"] = "25"
        ok, reasons, _ = e03.qualify_output(invalidated, answer, split_delivery)
        self.assertFalse(ok)
        self.assertIn("wrong_judgment", reasons)
        self.assertIn("wrong_ratio_pct", reasons)


    def test_p3_scoring_checks_actual_step_inputs_and_merge_input(self):
        pack = self._make_mini_pack(["E001", "E002", "E003"])
        run_dir = self.tmp / "p3_run"
        rc, out, err = run_cli("run", "--pack", pack, "--out", run_dir)
        self.assertEqual(rc, 0, err + out)

        def score(run_path, suffix):
            score_dir = self.tmp / f"p3_score_{suffix}"
            rc2, out2, err2 = run_cli("score", "--run", run_path,
                                      "--answers", pack / "answers.json",
                                      "--out", score_dir)
            self.assertEqual(rc2, 0, err2 + out2)
            return json.loads((score_dir / "scores.json").read_text())

        normal = score(run_dir, "normal")
        self.assertTrue(normal["groups"]["B"]["task_results"]["E002"]["qualified"])
        for group in ("C", "D"):
            for tid in ("E001", "E002", "E003"):
                task_detail = normal["groups"][group]["task_results"][tid]
                self.assertTrue(task_detail["qualified"], task_detail["reasons"])
                self.assertFalse(any("merge_input" in r for r in task_detail["reasons"]))
        # Normal B self-check received the actual previous output.
        rows = [json.loads(line) for line in (run_dir / "trajectories.jsonl").read_text().splitlines()
                if line.strip()]
        b_init = next(r for r in rows if r["task_id"] == "E002" and r["worker_id"] == "B-solo"
                      and r["step"] == "initial")
        b_self = next(r for r in rows if r["task_id"] == "E002" and r["worker_id"] == "B-solo"
                      and r["step"] == "self_check")
        b_self_input = json.loads((run_dir / b_self["input_path"]).read_text())
        self.assertEqual(b_self_input["previous_output"], b_init["output"])
        # D normal revision received the sealed other initial output.
        d_r1_init = next(r for r in rows if r["task_id"] == "E001" and r["worker_id"] == "D-R1"
                         and r["step"] == "initial")
        d_r2_init = next(r for r in rows if r["task_id"] == "E001" and r["worker_id"] == "D-R2"
                         and r["step"] == "initial")
        d_r1_rev = next(r for r in rows if r["task_id"] == "E001" and r["worker_id"] == "D-R1"
                        and r["step"] == "revision")
        d_r1_input = json.loads((run_dir / d_r1_rev["input_path"]).read_text())
        self.assertEqual(d_r1_input["previous_output"], d_r1_init["output"])
        self.assertEqual(d_r1_input["peer_initial"], d_r2_init["output"])

        def variant(name, task_id, group, worker_id, step, fn):
            copied = self.tmp / f"p3_run_{name}"
            shutil.copytree(run_dir, copied)
            self._mutate_run_input(copied, task_id, group, worker_id, step, fn)
            return score(copied, name)

        scores = variant("b_peer", "E002", "B", "B-solo", "initial",
                         lambda obj: obj.__setitem__("peer_initial", {
                             "judgment": "meets", "reason_code": "meets_threshold",
                             "citations": ["D1"], "ratio_pct": "25"}))
        detail = scores["groups"]["B"]["task_results"]["E002"]
        self.assertFalse(detail["qualified"])
        self.assertFalse(detail["judgeable"])
        self.assertIn("premature_peer_input:B-solo:initial", detail["reasons"])
        self.assertIn("unjudged_tasks:B", scores["ranking_blocked_reasons"])

        scores = variant("b_prev_null", "E002", "B", "B-solo", "self_check",
                         lambda obj: obj.__setitem__("previous_output", None))
        detail = scores["groups"]["B"]["task_results"]["E002"]
        self.assertFalse(detail["judgeable"])
        self.assertIn("missing_previous_output:B-solo:self_check", detail["reasons"])

        def change_material_value(obj):
            for material in obj["delivery"]["materials"]:
                if "current" in material.get("values", {}):
                    material["values"]["current"] = "155"
                    return
            obj["delivery"]["materials"][0].setdefault("values", {})["current"] = "155"

        scores = variant("b_material", "E002", "B", "B-solo", "initial", change_material_value)
        detail = scores["groups"]["B"]["task_results"]["E002"]
        self.assertFalse(detail["judgeable"])
        self.assertTrue(any(r in detail["reasons"] for r in (
            "inconsistent_task_delivery", "delivery_material_set_mismatch",
            "input_integrity:B-solo:initial")))

        def inject_nested_label(obj):
            obj["delivery"]["materials"][0].setdefault("values", {})["key_event"] = True

        scores = variant("nested_label", "E002", "B", "B-solo", "initial", inject_nested_label)
        detail = scores["groups"]["B"]["task_results"]["E002"]
        self.assertFalse(detail["judgeable"])
        self.assertIn("answer_or_label_in_delivery", detail["reasons"])

        scores = variant("c_peer", "E002", "C", "C-R1", "initial",
                         lambda obj: obj.__setitem__("peer_initial", {"judgment": "meets"}))
        detail = scores["groups"]["C"]["task_results"]["E002"]
        self.assertFalse(detail["judgeable"])
        self.assertIn("premature_peer_input:C-R1:initial", detail["reasons"])

        scores = variant("d_no_peer", "E001", "D", "D-R1", "revision",
                         lambda obj: obj.__setitem__("peer_initial", None))
        detail = scores["groups"]["D"]["task_results"]["E001"]
        self.assertFalse(detail["judgeable"])
        self.assertIn("missing_peer_initial:D-R1:revision", detail["reasons"])

        def wrong_peer(obj):
            obj["peer_initial"]["judgment"] = "insufficient"
            obj["peer_initial"]["reason_code"] = "missing_base"

        scores = variant("d_wrong_peer", "E001", "D", "D-R1", "revision", wrong_peer)
        detail = scores["groups"]["D"]["task_results"]["E001"]
        self.assertFalse(detail["judgeable"])
        self.assertIn("peer_initial_mismatch:D-R1:revision", detail["reasons"])

        def break_merge_input(obj):
            obj["reviewer_final"]["C-R1"]["judgment"] = "below"
            obj["reviewer_final"]["C-R1"]["reason_code"] = "below_threshold"

        scores = variant("merge_mismatch", "E001", "C", "C-merge", "merge", break_merge_input)
        detail = scores["groups"]["C"]["task_results"]["E001"]
        self.assertFalse(detail["qualified"])
        self.assertFalse(detail["judgeable"])
        self.assertIn("merge_input_mismatch", detail["reasons"])

    def test_p4_missing_duplicate_cost_ratio_requirement_and_ratio_display(self):
        pack = self._make_mini_pack(["E001", "E002", "E003"], groups=["A", "B"])
        run_dir = self.tmp / "p4_run"
        rc, out, err = run_cli("run", "--pack", pack, "--out", run_dir)
        self.assertEqual(rc, 0, err + out)

        def score(run_path, suffix, answers_path=None):
            score_dir = self.tmp / f"p4_score_{suffix}"
            rc2, out2, err2 = run_cli("score", "--run", run_path,
                                      "--answers", answers_path or (pack / "answers.json"),
                                      "--out", score_dir)
            self.assertEqual(rc2, 0, err2 + out2)
            return json.loads((score_dir / "scores.json").read_text())

        normal = score(run_dir, "normal")
        self.assertEqual(normal["tasks_total"], 3)
        self.assertEqual(normal["key_events_total"], 2)
        self.assertEqual(normal["groups"]["A"]["qualified_on_time"], 3)
        self.assertEqual(normal["groups"]["A"]["resources"]["sim_tokens"], 300)
        self.assertEqual(normal["groups"]["B"]["qualified_on_time"], 3)
        self.assertEqual(normal["groups"]["B"]["resources"]["sim_tokens"], 600)
        self.assertEqual(normal["groups"]["B"]["resources"]["sim_calls"], 6)

        # Missing execution record: retain known lower bound and gap, no definite unit price.
        missing = self.tmp / "p4_missing"
        shutil.copytree(run_dir, missing)
        rows = [json.loads(line) for line in (missing / "trajectories.jsonl").read_text().splitlines()
                if line.strip()]
        rows = [r for r in rows if not (r["task_id"] == "E002" and r["group"] == "B"
                                         and r["step"] == "initial")]
        (missing / "trajectories.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
        scores = score(missing, "missing")
        b_detail = scores["groups"]["B"]
        self.assertEqual(scores["tasks_total"], 3)
        self.assertEqual(scores["key_events_total"], 2)
        self.assertEqual(b_detail["qualified_on_time"], 2)
        self.assertEqual(b_detail["resources"]["sim_tokens"], 500)
        self.assertEqual(b_detail["resources"]["sim_calls"], 5)
        self.assertEqual(b_detail["resources"]["missing_required_steps"], 1)
        self.assertEqual(b_detail["resources"]["known_not_executed_calls"], 0)
        self.assertFalse(b_detail["resources"]["cost_complete"])
        self.assertIsNone(b_detail["cost_per_qualified"])
        self.assertEqual(b_detail["cost_per_qualified_reason"],
                         "incomplete_or_duplicate_attempt_records")
        self.assertEqual(b_detail["resources"]["known_lower_bound"]["sim_tokens"], 500)
        self.assertIn("unjudged_tasks:B", scores["ranking_blocked_reasons"])
        self.assertIn("incomplete_attempt_records:B", scores["ranking_blocked_reasons"])

        # Known not-executed call is distinguished from a lost execution record.
        known_not = self.tmp / "p4_known_not"
        shutil.copytree(run_dir, known_not)
        rows = [json.loads(line) for line in (known_not / "trajectories.jsonl").read_text().splitlines()
                if line.strip()]
        for row in rows:
            if row["task_id"] == "E002" and row["group"] == "B" and row["step"] == "initial":
                row["status"] = "budget_exceeded"
                row["output"] = None
                row["error"] = "task budget exceeded before call"
                row["cost"] = {"sim_calls": 0, "sim_tokens": 0, "sim_ms": 0,
                               "real_elapsed_ns": 0, "cost_known": True}
        (known_not / "trajectories.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
        scores = score(known_not, "known_not")
        b_detail = scores["groups"]["B"]
        self.assertEqual(b_detail["resources"]["known_not_executed_calls"], 1)
        self.assertEqual(b_detail["resources"]["missing_required_steps"], 0)

        # Exact duplicate row is not double-counted and gives no definite unit price.
        duplicate = self.tmp / "p4_duplicate"
        shutil.copytree(run_dir, duplicate)
        rows = [json.loads(line) for line in (duplicate / "trajectories.jsonl").read_text().splitlines()
                if line.strip()]
        target = next(r for r in rows if r["task_id"] == "E002" and r["group"] == "A")
        rows.append(copy.deepcopy(target))
        (duplicate / "trajectories.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
        scores = score(duplicate, "duplicate")
        a_detail = scores["groups"]["A"]
        self.assertEqual(scores["tasks_total"], 3)
        self.assertEqual(scores["key_events_total"], 2)
        self.assertEqual(a_detail["qualified_on_time"], 2)
        self.assertEqual(a_detail["resources"]["sim_tokens"], 300)
        self.assertEqual(a_detail["resources"]["sim_calls"], 3)
        self.assertEqual(a_detail["resources"]["duplicate_record_keys"], 1)
        self.assertEqual(a_detail["resources"]["known_lower_bound"]["sim_tokens"], 300)
        self.assertIsNone(a_detail["cost_per_qualified"])
        self.assertEqual(a_detail["cost_per_qualified_reason"],
                         "incomplete_or_duplicate_attempt_records")
        self.assertIn("duplicate_trajectory_rows",
                      a_detail["task_results"]["E002"]["reasons"])

        # Conflicting duplicate row is rejected and retains only an uncertain lower bound.
        duplicate_conflict = self.tmp / "p4_duplicate_conflict"
        shutil.copytree(run_dir, duplicate_conflict)
        rows = [json.loads(line) for line in (duplicate_conflict / "trajectories.jsonl").read_text().splitlines()
                if line.strip()]
        target = next(r for r in rows if r["task_id"] == "E002" and r["group"] == "A")
        conflicting_row = copy.deepcopy(target)
        conflicting_row["output"]["judgment"] = (
            "below" if target["output"]["judgment"] == "meets" else "meets")
        conflicting_row["output"]["reason_code"] = (
            "below_threshold" if conflicting_row["output"]["judgment"] == "below"
            else "meets_threshold")
        conflicting_row["output"]["ratio_pct"] = (
            "8" if conflicting_row["output"]["judgment"] == "below" else "25")
        rows.append(conflicting_row)
        (duplicate_conflict / "trajectories.jsonl").write_text(
            "\n".join(json.dumps(r) for r in rows) + "\n")
        scores = score(duplicate_conflict, "duplicate_conflict")
        a_detail = scores["groups"]["A"]
        self.assertEqual(a_detail["resources"]["duplicate_conflict_keys"], 1)
        self.assertEqual(a_detail["resources"]["sim_tokens"], 300)
        self.assertFalse(a_detail["resources"]["cost_known"])
        self.assertIsNone(a_detail["cost_per_qualified"])
        self.assertIn("conflicting_duplicate_rows",
                      a_detail["task_results"]["E002"]["reasons"])

        # Explicit numeric ratio requirement is enforced even when judgment/citations match.
        ratio_answers = json.loads((pack / "answers.json").read_text())
        ratio_answers["tasks"]["E001"]["required_ratio_pct"] = "5"
        ratio_answers_path = self.tmp / "p4_ratio_answers.json"
        ratio_answers_path.write_text(json.dumps(ratio_answers))
        ratio_run = self.tmp / "p4_ratio_run"
        shutil.copytree(run_dir, ratio_run)
        rows = [json.loads(line) for line in (ratio_run / "trajectories.jsonl").read_text().splitlines()
                if line.strip()]
        for row in rows:
            if row["task_id"] == "E001" and row["group"] == "A":
                row["output"]["ratio_pct"] = "975"
        (ratio_run / "trajectories.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
        scores = score(ratio_run, "ratio", ratio_answers_path)
        detail = scores["groups"]["A"]["task_results"]["E001"]
        self.assertFalse(detail["qualified"])
        self.assertIn("wrong_ratio_pct", detail["reasons"])

        # Repeating decimals are shown at uniform precision (or exact fraction), not repeat-cycle truncation.
        self.assertEqual(e03.format_ratio(Fraction(1, 15)), "0.0666666666")
        self.assertEqual(e03.format_ratio(Fraction(5, 9)), "0.5555555555")
        self.assertEqual(normal["groups"]["B"]["key_event_miss_rate_fraction"],
                         f"{normal['groups']['B']['key_events_unhandled']}/{normal['key_events_total']}")


if __name__ == "__main__":
    unittest.main()
