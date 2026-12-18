"""Repair one child installation after intentional cleanup of an internal file."""

import json
import shlex
import subprocess
import sys
from contextlib import contextmanager

import test_composite_cleanup
import test_fresh
from support import FIXTURES, LocalBackendTestCase


class CompositeRepairTests(LocalBackendTestCase):
    add_diagnostic_reader = test_composite_cleanup.CompositeCleanupTests.add_diagnostic_reader
    slurm_environment = test_composite_cleanup.CompositeCleanupTests.slurm_environment
    submissions = test_composite_cleanup.CompositeCleanupTests.submissions
    inject = test_composite_cleanup.CompositeCleanupTests.inject
    job_fault = test_composite_cleanup.CompositeCleanupTests.job_fault
    cleanup_command = test_composite_cleanup.CompositeCleanupTests.cleanup_command
    interrupt_cleanup = test_composite_cleanup.CompositeCleanupTests.interrupt_cleanup
    gated_replacement = test_fresh.FreshAttemptTests.gated_replacement

    def configure_workflow(self):
        test_composite_cleanup.CompositeCleanupTests.configure_workflow(self)
        self.pair_only = self.workflow.read_text()
        trace = shlex.quote(str(self.work / "trace.txt"))
        self.library.write_text(self.library.read_text().replace(
            "cat {a}", f"echo Join >> {trace}; cat {{a}}"))
        self.workflow.write_text(self.workflow.read_text().replace("gwf.task(", "pair = gwf.task(") + f'''
from library import Left
outside = gwf.task(Left(pair.outputs["report"], trace="echo Outside >> {trace}; "), alias="Outside")
gwf.task(Left(outside.outputs["text"], trace="echo Last >> {trace}; "), alias="Last")
''')

    def status(self):
        return {row["name"]: row for row in json.loads(
            self.cli_result("status", "--json", "--details", "*").stdout)["tasks"]}

    def attempts(self):
        return {name: row["attempt_id"] for name, row in self.status().items()}

    def changed_attempts(self, before):
        return {task for task, attempt in self.attempts().items() if attempt != before[task]}

    def clean_diagnostics(self):
        self.interrupt_cleanup("compacted_cleanup_before_intent", 114)
        self.assertFalse(self.diagnostics.exists())
        self.assertIn(f"Output {self.diagnostics}: Already removed", self.cli("clean", "Pair/Join"))

    def damage_after_cleanup(self):
        self.run_complete()
        before = self.attempts()
        self.clean_diagnostics()
        self.summary.write_text("damaged summary")
        return before

    def test_changed_join_defers_until_rights_cleaned_text_is_repaired(self):
        self.run_complete()
        before = self.attempts()
        self.interrupt_cleanup("compacted_cleanup_before_intent", 114, owner="Pair/Right")
        self.assertFalse(self.right.exists())
        self.library.write_text(self.library.read_text().replace("cat {a} {b}", "cat {b} {a}"))
        preview = self.cli("run", "--dry-run", "--details")
        self.assertRegex(preview, r"Task Pair/Right\s+Repair\s")
        for task in ("Pair/Join", "Pair", "Outside", "Last"):
            self.assertRegex(preview, rf"Task {task}\s+Defer\s")
        self.assertIn("Would submit 1 job across 1 Task", preview)
        self.assertIn("Submitted 1 job across 1 Task", self.run_complete())
        self.assertEqual(self.attempts(), before)
        self.assertEqual(self.right.read_text(), "extra\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.trace(), {"Join": 1, "Outside": 1, "Last": 1})
        self.assertIn("Submitted 11 jobs across 4 Tasks", self.run_complete())
        self.assertEqual(self.changed_attempts(before), {"Pair/Join", "Pair", "Outside", "Last"})
        self.assertEqual(self.summary.read_text(), "extra\nhello\n")
        self.assertEqual(self.trace(), {"Join": 2, "Outside": 2, "Last": 2})
        self.assertNoSubmissions(self.cli("run"))

    def test_promoted_diagnostics_resume_whole_set_repair_without_regenerating_join_inputs(self):
        self.run_complete()
        before = self.attempts()
        self.clean_diagnostics()
        self.cli("clean", "Pair/Inner", "Pair/Right", "--delete")
        self.library.write_text(self.library.read_text().replace('join.outputs["summary"]', 'join.outputs["diagnostics"]'))
        self.submit_repair_with_fault(crash_after_results_removal=True, result_directory="Join")
        self.settle()
        self.assertFalse(self.summary.exists())
        self.assertFalse(self.diagnostics.exists())
        preview = self.cli("run", "--dry-run")
        for task in ("Pair", "Outside", "Last"):
            self.assertRegex(preview, rf"Task {task}\s+Defer\s")
        self.assertIn("Would submit 1 job across 1 Task", preview)
        self.submit_repair_with_fault(compaction_fault="after-consolidating")
        self.settle()
        pending = self.status()
        self.assertEqual(pending["Pair/Join"]["next_action"], "finish")
        self.assertEqual(pending["Pair"]["next_action"], "defer")
        self.assertIn("Submitted 1 job across 1 Task", self.cli("run"))
        self.settle()
        self.assertEqual(self.attempts(), before)
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertIn("Submitted 8 jobs across 3 Tasks", self.cli("run"))
        self.settle()
        self.assertEqual(self.changed_attempts(before), {"Pair", "Outside", "Last"})
        self.assertEqual((self.work / "results/Last/value.txt").read_text(), "12 summary\n")
        self.assertEqual(self.trace(), {"Join": 1, "Outside": 2, "Last": 2})
        self.assertFalse(self.left.exists())
        self.assertFalse(self.right.exists())
        self.assertNoSubmissions(self.cli("run"))

    def test_new_reader_retries_after_interrupted_repair_of_cleaned_diagnostics(self):
        self.run_complete("Pair")
        before = self.attempts()
        self.clean_diagnostics()
        self.add_diagnostic_reader()
        self.job_fault(crash_after_results_removal=True, result_directory="Join")
        job = "child_4_Pair_4_Join__gwflow_complete"
        receipt = self.cli("-b", "recovery_fixture", "run", "Pair/Late", env=self.inject(job_fault=job))
        self.assertIn("Submitted 4 jobs across 2 Tasks", receipt)
        self.settle()
        self.assertFalse(self.diagnostics.exists())
        self.assertFalse((self.results / "Late/value.txt").exists())
        interrupted = self.attempts()
        self.assertIsNotNone(interrupted["Pair/Late"])
        self.assertEqual(interrupted["Pair/Join"], before["Pair/Join"])
        self.assertIn("Submitted 4 jobs across 2 Tasks", self.cli("run", "Pair/Late"))
        self.settle()
        self.assertEqual(self.attempts(), interrupted)
        self.assertEqual(self.trace(), {"Join": 1})
        self.assertEqual((self.results / "Late/value.txt").read_text(), "12 summary\n")
        self.assertNoSubmissions(self.cli("run", "Pair/Late"))

    def test_demand_for_diagnostics_rechecks_omitted_summary_reader_before_replacement(self):
        self.run_complete("Pair")
        before = self.attempts()
        self.interrupt_cleanup("compacted_cleanup_after_intent", 115)
        self.assertFalse(self.diagnostics.exists())
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", "Outside", env=env)
        self.finish()
        reader = next(job for job in self.submissions() if job["name"].startswith("Outside__write__"))
        self.workflow.write_text(self.pair_only)
        self.add_diagnostic_reader()
        preview = self.cli("run", "Pair/Late", "--dry-run", env=env)
        self.assertIn("Would remove previous retained results for Tasks: Pair/Join", preview)
        self.assertIn("Would submit 6 jobs across 2 Tasks", preview)
        refused = self.gated_replacement("local", env, "Pair/Join", ["Pair/Late"],
                                         {"squeue": {reader["id"]: {"state": "RUNNING"}}})
        self.assertIn("Outside", refused)
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertFalse(self.diagnostics.exists())
        blocked = self.cli("run", "Pair/Late", env=env, success=False)
        self.assertIn("Outside", blocked)
        self.assertNoSubmissions(blocked)
        (self.work / "slurm-observations.json").unlink()
        self.assertIn("Submitted 6 jobs across 2 Tasks", self.cli("run", "Pair/Late", env=env))
        self.finish()
        self.assertNotEqual(self.task_attempts(env=env)["Pair/Join"], before["Pair/Join"])
        self.assertEqual((self.results / "Late/value.txt").read_text(), "12 summary\n")
        self.assertEqual(self.trace(), {"Join": 2, "Outside": 1})

    def submit_repair_with_fault(self, *, slurm_env=None, **options):
        self.job_fault(**options)
        job = "child_4_Pair_4_Join__gwflow_complete"
        if slurm_env is None:
            output = self.cli("-b", "recovery_fixture", "run", env=self.inject(job_fault=job))
        else:
            output = self.cli("-b", "slurm", "run", "Pair/Join",
                              env={**slurm_env, "GWFLOW_TEST_SLURM_JOB_FAULT": job})
        self.assertIn("Submitted 1 job across 1 Task", output)

    def test_interrupted_repair_preserves_history_through_compaction_retry(self):
        self.run_complete()
        before = self.attempts()
        self.clean_diagnostics()
        completions = [self.status()["Pair/Join"]["jobs"][-1]["submission_name"]]
        self.summary.write_text("damaged summary")
        for fault in ({"crash_during_copy": True}, {"crash_during_results_removal": True},
                      {"crash_after_results_install": True}, {"compaction_fault": "after-consolidating"}):
            with self.subTest(fault=fault):
                self.submit_repair_with_fault(**fault)
                self.settle()
                status = self.status()
                join = status["Pair/Join"]
                self.assertEqual(join["attempt_id"], before["Pair/Join"])
                self.assertEqual(join["next_action"], "finish", join)
                self.assertEqual(status["Outside"]["next_action"], "defer")
                completions.append(join["jobs"][-1]["submission_name"])
                if "crash_during_copy" in fault:
                    self.assertEqual(self.summary.read_text(), "damaged summary")
                    self.assertFalse(self.diagnostics.exists())
                elif "crash_during_results_removal" in fault:
                    self.assertFalse(self.summary.exists())
                else:
                    self.assertEqual(self.summary.read_text(), "hello\nextra\n")
                    self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertIn("record compaction unfinished", join["reason"]["message"])
        self.assertIn("Submitted 1 job", self.cli("run"))
        self.settle()
        self.cli("wait", "--timeout", "10")
        self.assertEqual(before, self.attempts())
        self.assertEqual(self.trace(), {"Join": 1, "Outside": 1, "Last": 1})
        history = self.cli("logs", "Pair/Join", "--history", "--details")
        current = self.cli("logs", "Pair/Join", "--details")
        self.assertEqual(len(set(completions)), 5)
        for submission in completions:
            self.assertIn(submission, history)
            self.assertNotIn(submission, current)
        self.assertIn(f"Output {self.diagnostics}: Eligible", self.cli("clean", "Pair/Join"))

    @contextmanager
    def before_installation(self, *, slurm_env=None):
        held, release = self.work / "installation-held", self.work / "installation-release"
        try:
            self.submit_repair_with_fault(slurm_env=slurm_env, gate_after_installation_intent=True)
            self.wait_for(held.exists)
            yield
        finally:
            release.touch()
        self.settle()
        held.unlink()
        release.unlink()

    def test_changed_prepared_diagnostics_stop_replacement_of_the_summary(self):
        before = self.damage_after_cleanup()
        with self.before_installation():
            staged, = (self.work / ".gwf/gwflow/staging").rglob("diagnostics.txt")
            self.assertEqual(staged.read_text(), "12 summary\n")
            staged.write_text("damaged copy")
        self.assertEqual(self.summary.read_text(), "damaged summary")
        self.assertFalse(self.diagnostics.exists())
        self.assertIn("Submitted 1 job", self.cli("run"))
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertEqual(self.attempts(), before)

    def test_removal_interrupted_after_an_empty_diagnostics_subdirectory_can_resume(self):
        self.library.write_text(self.library.read_text().replace(
            'path=name + ".txt"', 'path="notes/diagnostics.txt" if name == "diagnostics" else "summary.txt"'))
        self.diagnostics = self.summary.parent / "notes/diagnostics.txt"
        before = self.damage_after_cleanup()
        self.submit_repair_with_fault(crash_after_results_removal=True, result_directory="notes")
        self.settle()
        self.assertTrue(self.summary.parent.exists())
        self.assertFalse(self.diagnostics.parent.exists())
        self.assertIn("Submitted 1 job", self.cli("run"))
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertEqual(self.attempts(), before)
        self.assertEqual(self.trace(), {"Join": 1, "Outside": 1, "Last": 1})

    def test_recreated_diagnostics_during_repair_protect_the_old_installation(self):
        before = self.damage_after_cleanup()
        with self.before_installation():
            self.diagnostics.write_text("recreated")
        self.assertEqual(self.summary.read_text(), "damaged summary")
        self.assertEqual(self.diagnostics.read_text(), "recreated")
        self.assertNoSubmissions(self.cli("run", "Pair/Join", success=False))
        self.diagnostics.unlink()
        self.assertIn("Submitted 1 job", self.cli("run", "Pair/Join"))
        self.settle()
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertEqual(self.attempts(), before)

    def test_fresh_join_rechecks_cleanup_even_across_interrupted_initializations(self):
        self.run_complete()
        self.cli("clean", "Pair/Join", "--delete")
        self.assertFalse(self.diagnostics.exists())
        self.summary.write_text("damaged summary")
        interrupted = subprocess.run(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "before_removal",
             "Pair/Join", "run", "Pair/Join"], cwd=self.work, text=True, capture_output=True, timeout=30)
        self.assertEqual(interrupted.returncode, 92, interrupted.stdout + interrupted.stderr)
        refused = self.gated_replacement("local", None, "Pair/Join", ["Pair/Join", "--force"], {},
                                         when_held=lambda: self.diagnostics.write_text("recreated"))
        self.assertIn("recreated", refused)
        for args in (("--dry-run",), ()):
            blocked = self.cli("run", "Pair/Join", *args, success=False)
            self.assertNoSubmissions(blocked)
            self.assertIn("recreated", blocked)
        self.assertEqual(self.summary.read_text(), "damaged summary")
        self.assertEqual(self.diagnostics.read_text(), "recreated")
        self.diagnostics.unlink()
        self.assertIn("Submitted 3 jobs", self.run_complete("Pair/Join"))
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertEqual(self.trace(), {"Join": 2, "Outside": 1, "Last": 1})

    def test_changed_destination_timestamp_invalidates_outside_only_after_reassessment(self):
        self.run_complete()
        before = self.attempts()
        original = self.summary.stat().st_mtime_ns
        self.clean_diagnostics()
        self.summary.unlink()
        self.submit_repair_with_fault(unsupported_mtime=True)
        self.finish()
        self.assertNotEqual(self.summary.stat().st_mtime_ns, original)
        self.assertEqual(self.attempts(), before)
        self.assertEqual(self.trace(), {"Join": 1, "Outside": 1, "Last": 1})
        self.assertIn("Submitted 6 jobs across 2 Tasks", self.run_complete())
        self.assertEqual(self.changed_attempts(before), {"Outside", "Last"})
        self.assertEqual(self.trace(), {"Join": 1, "Outside": 2, "Last": 2})
        self.assertEqual((self.work / "results/Last/value.txt").read_text(), "hello\nextra\n")

    def test_unavailable_or_discarded_diagnostic_sources_require_a_fresh_join_then_outside(self):
        self.run_complete()
        for count, reason in enumerate(("changed", "missing", "marked", "deleted"), start=2):
            with self.subTest(reason=reason):
                before = self.attempts()
                source, = (self.work / "work").rglob(f"{before['Pair/Join']}/**/committed/diagnostics")
                if reason == "marked":
                    self.interrupt_cleanup("compacted_cleanup_after_intent", 115)
                    self.assertEqual(source.read_text(), "12 summary\n")
                elif reason == "deleted":
                    self.cli("clean", "Pair/Join", "--delete")
                    self.assertFalse(source.exists())
                else:
                    self.clean_diagnostics()
                    if reason == "missing":
                        source.unlink()
                    else:
                        source.write_text("invalid diagnostic source")
                self.assertFalse(self.diagnostics.exists())
                self.assertNoSubmissions(self.cli("run"))
                self.summary.write_text("damaged summary")
                preview = self.cli("run", "Pair/Join", "--dry-run")
                self.assertRegex(preview, r"Task Pair/Join\s+Run\s+")
                self.assertIn("Would remove previous retained results for Tasks: Pair/Join", preview)
                self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete("Pair/Join"))
                self.assertEqual(self.summary.read_text(), "hello\nextra\n")
                self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
                self.assertEqual(self.changed_attempts(before), {"Pair/Join"})
                self.assertIn("Submitted 8 jobs across 3 Tasks", self.run_complete())
                self.assertEqual(self.changed_attempts(before), {"Pair/Join", "Pair", "Outside", "Last"})
                self.assertEqual(self.trace(), {"Join": count, "Outside": count, "Last": count})
                self.assertIn(before["Pair/Join"], self.cli("logs", "Pair/Join", "--history"))

    def test_repair_rechecks_earlier_omitted_reader_before_removal_and_on_resume(self):
        self.run_complete("Pair")
        self.clean_diagnostics()
        env = self.slurm_environment()
        self.stop_worker(self.worker)
        self.worker = self.start_worker(env=env)
        self.job_fault(crash_before_execution=True)
        self.cli("-b", "slurm", "run", "Outside", env={**env, "GWFLOW_TEST_SLURM_JOB_FAULT": "Outside__write"})
        self.settle()
        self.cli("-b", "slurm", "run", "Outside", env=env)
        self.settle()
        earlier, retry = [job for job in self.submissions() if job["name"].startswith("Outside__write__")]
        self.assertNotEqual(earlier["name"], retry["name"])
        self.assertEqual(self.trace(), {"Join": 1, "Outside": 1})
        self.workflow.write_text(self.pair_only)
        self.summary.write_text("damaged summary")
        overrides = self.work / "slurm-observations.json"

        def late_reader(*, uncertain):
            with self.before_installation(slurm_env=env):
                observation = {"squeue": {earlier["id"]: {"state": "RUNNING"}}}
                if uncertain:
                    observation["sacct"] = {earlier["id"]: {"state": "COMPLETED", "name": "other"}}
                overrides.write_text(json.dumps(observation))
            refused = self.cli("-b", "slurm", "run", "Pair/Join", "--dry-run", env=env, success=False)
            self.assertIn("Outside", refused)
            if uncertain:
                self.assertIn(earlier["name"], refused)
            overrides.unlink()

        late_reader(uncertain=True)
        self.assertEqual(self.summary.read_text(), "damaged summary")
        self.assertFalse(self.diagnostics.exists())
        self.submit_repair_with_fault(slurm_env=env, crash_after_results_removal=True, result_directory="Join")
        self.settle()
        self.assertFalse(self.summary.parent.exists())
        late_reader(uncertain=False)
        self.assertFalse(self.summary.parent.exists())
        self.cli("-b", "slurm", "run", "Pair/Join", env=env)
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertEqual(self.trace(), {"Join": 1, "Outside": 1})

    def test_summary_damage_restores_the_entire_set_until_another_explicit_cleanup(self):
        self.run_complete()
        before = self.attempts()
        self.diagnostics.unlink()
        preview = self.cli("run", "--dry-run", "--details")
        self.assertIn(f"missing retained output: {self.diagnostics}", preview)
        self.assertIn("Submitted 1 job", self.run_complete())
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.clean_diagnostics()
        self.assertNoSubmissions(self.cli("run"))
        self.summary.write_text("damaged summary")
        preview = self.cli("run", "--dry-run", "--details")
        self.assertIn(f"retained metadata changed: {self.summary}", preview)
        self.assertNotIn(f"missing retained output: {self.diagnostics}", preview)
        self.assertIn(f"restore cleaned output: {self.diagnostics}", preview)
        status = self.status()
        self.assertEqual(status["Pair/Join"]["next_action"], "repair")
        for task in ("Pair", "Outside", "Last"):
            self.assertEqual(status[task]["next_action"], "defer", status[task])
        self.assertIn("Submitted 1 job", self.run_complete())
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.attempts(), before)
        self.assertEqual(self.trace(), {"Join": 1, "Outside": 1, "Last": 1})
        self.assertIn(f"Output {self.diagnostics}: Removed", self.cli("clean", "Pair/Join", "--delete"))
        self.assertFalse(self.diagnostics.exists())
        self.assertNoSubmissions(self.cli("run"))
