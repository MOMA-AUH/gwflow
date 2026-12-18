"""Read public outputs through installed commands and managed workers."""

import json
import shlex
import shutil

import test_fresh
import test_managed_recovery
import test_slurm_identity
from support import FIXTURES, LocalBackendTestCase


class ExposedOutputTests(LocalBackendTestCase):
    slurm_environment = test_managed_recovery.ManagedCoordinationTests.slurm_environment
    submissions = test_slurm_identity.SlurmIdentityTests.submissions
    inject = test_managed_recovery.ManagedCoordinationTests.inject
    gated_replacement = test_fresh.FreshAttemptTests.gated_replacement

    def configure_workflow(self):
        self.library = self.work / "library.py"
        shutil.copy(FIXTURES / "composites.py", self.library)
        self.workflow = self.work / "workflow.py"
        self.pair_only = """
from pathlib import Path
from shlex import quote

from gwflow import Workflow
from library import Left, Pair

gwf = Workflow()
pair = gwf.task(Pair("input.txt"))
"""
        self.reader = """
trace = f"echo Outside >> {quote(str(Path('trace.txt').resolve()))}; "
gwf.task(Left(pair.outputs["report"], trace=trace), alias="Outside")
"""
        self.workflow.write_text(self.pair_only + self.reader)
        self.summary = self.work / "results/Pair/Join/summary.txt"
        self.outside = self.work / "results/Outside/value.txt"

    def test_outside_reads_joins_single_installed_summary_through_pair(self):
        preview = self.cli("run", "Outside", "--dry-run", "--details")
        self.assertIn("Would submit 16 jobs across 6 Tasks", preview)
        self.assertIn("Submitted 16 jobs across 6 Tasks", self.run_complete("Outside"))
        self.assertEqual(self.outside.read_text(), "hello\nextra\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        results = self.work / "results/Pair"
        self.assertEqual({str(path.relative_to(results)) for path in results.rglob("*")
                          if path.is_file() or path.is_symlink()},
                         {"branch/outputs/left/value.txt", "Right/value.txt",
                          "Join/summary.txt", "Join/diagnostics.txt"})
        self.assertNoSubmissions(self.cli("run", "Outside"))
        self.assertEqual(self.trace(), {"Outside": 1})

    def test_running_outside_protects_join_even_when_omitted_from_the_workflow(self):
        hold = self.work / "hold"
        hold.touch()
        workflow = self.pair_only + self.reader.replace('gwf.task(Left(', '''
trace += f"while test -e {quote(str(Path('hold').resolve()))}; do sleep .05; done; "
gwf.task(Left(''')
        self.workflow.write_text(workflow)
        self.cli("run", "Outside")
        try:
            self.wait_for(lambda: (self.work / "trace.txt").exists())
            self.library.write_text(self.library.read_text().replace("cat {a}", "true; cat {a}"))
            for declaration in (workflow, self.pair_only):
                self.workflow.write_text(declaration)
                for options in (("--dry-run",), ()):
                    error = self.cli("run", "Pair/Join", *options, success=False)
                    self.assertIn("Active consumers block replacement: Outside", error)
                    self.assertNoSubmissions(error)
                    self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        finally:
            hold.unlink()
        self.finish()
        self.assertEqual(self.outside.read_text(), "hello\nextra\n")
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete("Pair/Join"))

    def check_held_branch(self, *, slurm, supersede):
        self.library.write_text(self.library.read_text().replace('    task.retain("report",', '''
    from pathlib import Path
    from shlex import quote
    hold = quote(str(Path("hold").resolve()))
    fail = quote(str(Path("fail").resolve()))
    check = f"while test -e {hold}; do sleep .05; done; if test -e {fail}; then exit 1; fi; "
    task.task(Left(source, trace=check), alias="Audit")
    task.retain("report",'''))
        env = self.slurm_environment() if slurm else None
        if slurm:
            self.configure(backend="slurm")
        hold, fail = self.work / "hold", self.work / "fail"
        hold.touch()
        fail.touch()
        try:
            self.cli("run", "Outside", env=env)
            self.wait_for(self.summary.exists)
            self.assertEqual(self.summary.read_text(), "hello\nextra\n")
            self.assertRegex(self.cli("logs", "Outside", "--details", env=env), r"Outside__gwflow_prepare.*queued")
        finally:
            hold.unlink()
        self.settle()
        self.assertFalse((self.work / "trace.txt").exists())
        self.assertFalse(self.outside.exists())
        fail.unlink()
        before = self.task_attempts(env=env)
        if supersede:
            self.library.write_text(self.library.read_text().replace("trace=check", 'trace=check + "true; "'))
        self.cli("run", "Outside", env=env)
        self.settle()
        self.assertEqual(self.outside.read_text(), "hello\nextra\n")
        self.assertEqual(self.trace(), {"Outside": 1})
        self.assertNoSubmissions(self.cli("run", "Outside", env=env))
        after = self.task_attempts(env=env)
        self.assertEqual({name for name in before if before[name] != after[name]},
                         {"Pair/Audit", "Pair", "Outside"} if supersede else set())

    def test_outside_waits_for_unexposed_child_and_recovers_after_failure(self):
        self.check_held_branch(slurm=False, supersede=False)

    def test_slurm_outside_waits_for_unexposed_child_and_recovers_after_failure(self):
        self.check_held_branch(slurm=True, supersede=False)

    def test_outside_rebinds_after_unexposed_child_is_superseded(self):
        self.check_held_branch(slurm=False, supersede=True)

    def test_slurm_outside_rebinds_after_unexposed_child_is_superseded(self):
        self.check_held_branch(slurm=True, supersede=True)

    def job_fault(self, **options):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps(options))

    def check_compaction(self, *, slurm):
        self.job_fault(gate_before_compaction=True, compaction_fault="error-during-deletion")
        job = "Pair__gwflow_complete"
        if slurm:
            self.configure(backend="slurm")
            env = self.slurm_environment()
            options, fault = (), {**env, "GWFLOW_TEST_SLURM_JOB_FAULT": job}
        else:
            env = None
            options, fault = ("-b", "recovery_fixture"), self.inject(job_fault=job)
        try:
            self.cli(*options, "run", "Outside", env=fault)
            self.wait_for((self.work / "Pair-compaction-held").exists)
            self.assertEqual(self.summary.read_text(), "hello\nextra\n")
            self.assertRegex(self.cli("logs", "Outside", "--details", env=env), r"Outside__gwflow_prepare.*queued")
        finally:
            (self.work / "Pair-compaction-release").touch()
        self.settle()
        self.assertFalse((self.work / "trace.txt").exists())
        before = self.task_attempts(env=env)
        preview = self.cli("run", "Outside", "--dry-run", env=env)
        self.assertIn("record compaction unfinished", preview)
        self.assertIn("Would submit 4 jobs across 2 Tasks", preview)
        self.assertIn("Submitted 4 jobs across 2 Tasks", self.cli("run", "Outside", env=env))
        self.settle()
        self.assertEqual(self.outside.read_text(), "hello\nextra\n")
        self.assertEqual(self.task_attempts(env=env), before)
        self.assertNoSubmissions(self.cli("run", env=env))

    def test_outside_waits_for_successful_pair_compaction(self):
        self.check_compaction(slurm=False)

    def test_slurm_outside_waits_for_successful_pair_compaction(self):
        self.check_compaction(slurm=True)

    def test_new_reader_and_rebinding_to_an_alias_of_the_same_file(self):
        self.library.write_text(self.library.read_text().replace('    task.retain("report",', '''
    task.retain("alternate", source=join.outputs["summary"])
    task.retain("report",'''))
        self.workflow.write_text(self.pair_only)
        self.run_complete()
        before = self.task_attempts()
        for binding in ("report", "alternate"):
            self.workflow.write_text(self.pair_only + self.reader.replace('outputs["report"]', f'outputs["{binding}"]'))
            self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete("Outside"))
            after = self.task_attempts()
            self.assertEqual({name for name in after if before.get(name) != after[name]}, {"Outside"})
            self.assertEqual(self.outside.read_text(), "hello\nextra\n")
            self.assertNoSubmissions(self.cli("run"))
            before = after
        self.assertEqual(self.trace(), {"Outside": 2})

    def test_two_exposures_bind_even_when_a_fresh_pair_preserves_the_file(self):
        self.library.write_text(self.library.read_text().replace('source=join.outputs["summary"]',
                                                               'source=inner.outputs["value"]'))
        self.run_complete("Outside")
        before = self.task_attempts()
        self.assertEqual(self.outside.read_text(), "hello\n")
        self.library.write_text(self.library.read_text().replace("cat {a}", "true; cat {a}"))
        self.assertIn("Submitted 5 jobs across 2 Tasks", self.run_complete("Pair"))
        self.assertEqual(self.trace(), {"Outside": 1})
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete("Outside"))
        after = self.task_attempts()
        self.assertEqual({name for name in before if before[name] != after[name]},
                         {"Pair", "Pair/Join", "Outside"})
        self.assertEqual(self.outside.read_text(), "hello\n")
        self.assertEqual(self.trace(), {"Outside": 2})
        self.assertNoSubmissions(self.cli("run"))

    def test_omitted_unresolved_outside_protects_join_before_computation_retry(self):
        env = self.slurm_environment()
        hold, fail = self.work / "hold", self.work / "fail"
        hold.touch()
        fail.touch()
        check = (f"while test -e {shlex.quote(str(hold))}; do sleep .05; done; "
                 f"if test -e {shlex.quote(str(fail))}; then exit 1; fi; ")
        self.library.write_text(self.library.read_text().replace("cat {a}", check + "cat {a}"))
        try:
            self.cli("-b", "slurm", "run", "Outside", env=env)
        finally:
            hold.unlink()
        self.settle()
        fail.unlink()
        self.workflow.write_text(self.pair_only)
        reader = next(job for job in self.submissions() if job["name"].startswith("Outside__gwflow_prepare__"))
        overrides = self.work / "slurm-observations.json"
        overrides.write_text(json.dumps({"sacct": {reader["id"]: {"name": "another-submission"}}}))
        for flags in (("--dry-run",), ()):
            error = self.cli("-b", "slurm", "run", "Pair/Join", *flags, env=env, success=False)
            self.assertIn(reader["name"], error)
            self.assertNoSubmissions(error)
        overrides.unlink()
        self.workflow.write_text(self.pair_only + self.reader)
        self.cli("-b", "slurm", "run", "Outside", env=env)
        self.settle()
        self.assertEqual(self.outside.read_text(), "hello\nextra\n")

    def check_queued_repair(self, *, stale_dependency):
        env = self.slurm_environment()
        self.configure(backend="slurm")
        self.stop_worker(self.worker)
        self.worker = self.start_worker(env=env)
        self.assertIn("Submitted 11 jobs across 4 Tasks", self.cli("run", "Pair/Join", env=env))
        self.finish()
        before = self.task_attempts(env=env)["Pair/Join"]
        diagnostics = self.summary.with_name("diagnostics.txt")
        diagnostics.write_text("changed")
        identity = self.summary.stat().st_ino
        self.job_fault(gate_after_manifest=True)
        try:
            self.cli("run", "Outside", env={**env, "GWFLOW_TEST_SLURM_JOB_FAULT":
                                             "child_4_Pair_4_Join__gwflow_complete"})
            self.wait_for((self.work / "manifest-held").exists)
            self.assertFalse(self.outside.exists())
            if stale_dependency:
                reader = next(job for job in self.submissions() if job["name"].startswith("Outside__gwflow_prepare__"))
                overrides = self.work / "slurm-observations.json"
                overrides.write_text(json.dumps({"squeue": {reader["id"]: {"state": "PENDING", "dependency": "(null)"}}}))
        finally:
            (self.work / "manifest-release").touch()
        self.settle()
        if stale_dependency:
            self.assertEqual(diagnostics.read_text(), "changed")
            self.assertEqual(self.summary.stat().st_ino, identity)
            self.assertFalse((self.work / "trace.txt").exists())
            overrides.unlink()
            self.cli("run", "Outside", env=env)
            self.settle()
        self.assertEqual(diagnostics.read_text(), "12 summary\n")
        self.assertEqual(self.outside.read_text(), "hello\nextra\n")
        self.assertEqual(self.task_attempts(env=env)["Pair/Join"], before)
        self.assertNoSubmissions(self.cli("run", env=env))

    def test_slurm_outside_queued_behind_exact_join_installation_can_read_after_repair(self):
        self.check_queued_repair(stale_dependency=False)

    def test_slurm_stale_outside_dependency_stops_join_before_removing_either_file(self):
        self.check_queued_repair(stale_dependency=True)

    def test_change_after_outside_preparation_stops_computation_until_rebound(self):
        self.run_complete("Pair")
        self.job_fault(gate_after_baseline=True)
        try:
            self.cli("-b", "recovery_fixture", "run", "Outside",
                     env=self.inject(job_fault="Outside__gwflow_prepare"))
            self.wait_for((self.work / "baseline-held").exists)
            (self.work / "input.txt").write_text("revised\n")
        finally:
            (self.work / "baseline-release").touch()
        self.settle()
        self.assertFalse((self.work / "trace.txt").exists())
        self.assertFalse(self.outside.exists())
        self.cli("run", "Outside")
        self.settle()
        self.assertEqual(self.outside.read_text(), "revised\nextra\n")
        self.assertEqual(self.trace(), {"Outside": 1})

    def test_outside_worker_rejects_recreated_join_input_after_its_own_preparation(self):
        self.run_complete("Pair")
        right = self.work / "results/Pair/Right/value.txt"
        saved = self.work / "saved.txt"
        shutil.copy2(right, saved)
        self.cli("clean", "Pair", "--delete")
        self.assertFalse(right.exists())
        self.job_fault(gate_after_baseline=True)
        try:
            self.cli("-b", "recovery_fixture", "run", "Outside",
                     env=self.inject(job_fault="Outside__gwflow_prepare"))
            self.wait_for((self.work / "baseline-held").exists)
            shutil.copy2(saved, right)
        finally:
            (self.work / "baseline-release").touch()
        self.settle()
        self.assertFalse((self.work / "trace.txt").exists())
        self.assertFalse(self.outside.exists())
        self.assertIn("recreated during cleanup", self.cli("logs", "Outside__write", "--stderr", "--no-pager"))
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(right.read_text(), "extra\n")

    def fail_slurm_reader(self):
        env = self.slurm_environment()
        self.job_fault(crash_before_execution=True)
        self.cli("-b", "slurm", "run", "Outside", env={**env, "GWFLOW_TEST_SLURM_JOB_FAULT": "Outside__write"})
        self.settle()
        self.assertFalse(self.outside.exists())
        return env

    def test_omitted_readers_earlier_submission_rechecked_before_removing_old_results(self):
        env = self.fail_slurm_reader()
        self.cli("-b", "slurm", "run", "Outside", env=env)
        self.settle()
        self.assertEqual(self.outside.read_text(), "hello\nextra\n")
        previous, current = [job for job in self.submissions() if job["name"].startswith("Outside__write__")]
        self.assertNotEqual(previous["name"], current["name"])
        self.workflow.write_text(self.pair_only)
        self.library.write_text(self.library.read_text().replace("cat {a}", "true; cat {a}"))
        active = {"squeue": {previous["id"]: {"state": "RUNNING"}}}
        refused = self.gated_replacement("local", env, "Pair+Join", ["Pair/Join"], active)
        self.assertIn("Active consumers block replacement: Outside", refused)
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        (self.work / "slurm-observations.json").unlink()
        self.assertIn("Submitted 3 jobs across 1 Task", self.cli("run", "Pair/Join", env=env))
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")

    def test_force_rechecks_omitted_reader_before_replacing_joins_results(self):
        env = self.fail_slurm_reader()
        reader = next(job for job in self.submissions() if job["name"].startswith("Outside__write__"))
        self.workflow.write_text(self.pair_only)
        overrides = self.work / "slurm-observations.json"
        overrides.write_text(json.dumps({"sacct": {reader["id"]: {"missing": True}}}))
        for flags in (("--dry-run",), ()):
            error = self.cli("run", "Pair", "--force", *flags, env=env, success=False)
            self.assertIn(reader["name"], error)
            self.assertNoSubmissions(error)
        overrides.unlink()
        self.assertIn("Would submit 13 jobs across 5 Tasks",
                      self.cli("run", "Pair", "--force", "--dry-run", env=env))
        active = {"squeue": {reader["id"]: {"state": "RUNNING"}}}
        refused = self.gated_replacement("local", env, "Pair+Join", ["Pair", "--force"], active)
        self.assertIn("Active consumers block replacement: Outside", refused)
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.summary.with_name("diagnostics.txt").read_text(), "12 summary\n")
        self.assertFalse(self.outside.exists())
        overrides.unlink()
        self.assertIn("Submitted 13 jobs across 5 Tasks", self.cli("run", "Pair", env=env))
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")

    def test_container_stages_public_name_and_transfers_to_ordinary_owner(self):
        self.use_apptainer_fixture()
        (self.work / "tool.sif").touch()
        self.workflow.write_text(self.pair_only.replace(
            "Workflow()", 'Workflow(results_staging_root="transfer")') + """
reader = Left(pair.outputs["report"], trace="test -f staged.txt; ")
reader.targets["write"].image = "tool.sif"
reader.targets["write"].stage_as = {"staged.txt": pair.outputs["report"]}
gwf.task(reader, alias="Outside")
""")
        self.run_complete("Outside")
        self.assertEqual(self.outside.read_text(), "hello\nextra\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertNoSubmissions(self.cli("run"))
