"""Fresh Task attempts, force propagation, and recoverable initialization."""

from collections import Counter
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys

from gwf.backends.local import Client, LocalStatus, get_socket_path

from record_fixtures import read_record, record_path, remove_record, write_record

from support import TASK_FACTORY, FIXTURES, LocalBackendTestCase
import test_managed
import test_managed_recovery


class FreshAttemptTests(LocalBackendTestCase):
    settle = test_managed.ManagedCliTests.settle
    inject = test_managed_recovery.ManagedCoordinationTests.inject
    def configure_workflow(self, consumer_command="cat {source} > {out}", *, consumer=True,
                           producer_prefixes=None, completion_defaults=None):
        trace = shlex.quote(str(self.work / "trace"))
        options = f"completion_defaults={completion_defaults!r}" if completion_defaults is not None else ""
        declaration = TASK_FACTORY + f"from gwflow import Task, Workflow, shell\ngwf = Workflow({options})\n"
        for name in ("a", "b"):
            command = f"echo {name} >> {trace}; printf {name} > private.txt; touch -m -d @946684800 private.txt"
            command = (producer_prefixes or {}).get(name, "") + command
            declaration += (
                "task = empty_task(inputs=[])\n"
                "target = task.target('compute', inputs=[], outputs=['private.txt'])\n"
                f"target << {command!r}\n"
                "task.retain('value', source=target.output('private.txt'), path='result.txt')\n"
                f"{name} = gwf.task(task, alias={name!r})\n"
            )
        if consumer:
            declaration += (
                "task = empty_task(inputs=[a.outputs['value']])\n"
                "target = task.target('compute', inputs=task.inputs, outputs=['copy.txt'])\n"
                f"target << shell({'echo c >> ' + trace + '; ' + consumer_command!r}, source=a.outputs['value'], out=target.output('copy.txt'))\n"
                "task.retain('value', source=target.output('copy.txt'), path='result.txt')\n"
                "gwf.task(task, alias='c')\n"
            )
        (self.work / "workflow.py").write_text(declaration)

    def attempts(self, *, success=True):
        return self.task_attempts(success=success)

    def failed_slurm_consumer(self):
        self.configure_workflow(consumer_command="cat {source} > {out}; exit 7")
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "c", env=env)
        self.settle()
        submissions = (self.work / "slurm-submitted.jsonl").read_text().splitlines()
        failed, = (job for job in map(json.loads, submissions) if job["name"].startswith("c__compute__"))
        self.assertIn("Retry", self.cli("-b", "slurm", "run", "c", "--dry-run", env=env))
        return env, failed

    def replacement_state(self, task, env):
        status = json.loads(self.cli_result("-b", "slurm", "status", task, "--json", env=env).stdout)
        selected, = status["tasks"]
        result = self.work / "results" / task / "result.txt"
        output = (result.stat().st_ino, result.read_bytes()) if result.exists() else None
        return {"attempt": selected["attempt_id"], "output": output,
                "submissions": (self.work / "slurm-submitted.jsonl").read_bytes()}

    def assert_task_replaced(self, task, env, before):
        run = self.cli("-b", "slurm", "run", task, "--force", env=env)
        self.assertIn("Submitted 3 jobs across 1 Task.", run)
        self.settle()
        self.assertNotEqual(self.replacement_state(task, env)["attempt"], before["attempt"])

    def check_force_after_history_expires(self, task):
        env, failed = self.failed_slurm_consumer()
        history = self.work / "slurm-observations.json"
        expired = json.dumps({"sacct": {failed["id"]: {"missing": True}}})
        history.write_text(expired)
        before = self.replacement_state(task, env)
        for flags in (("--dry-run",), ()):
            with self.subTest(flags=flags):
                output = self.cli("-b", "slurm", "run", task, "--force", *flags, env=env, success=False)
                self.assertIn(failed["name"], output)
                self.assertEqual(self.replacement_state(task, env), before)

        recovered = self.cli("-b", "slurm", "recover", "c", env=env)
        self.assertIn("Resolved submission " + failed["name"], recovered)
        for state in ("PENDING", "RUNNING"):
            with self.subTest(state=state):
                history.write_text(json.dumps({"squeue": {failed["id"]: {"state": state}},
                                               "sacct": {failed["id"]: {"missing": True}}}))
                output = self.cli("-b", "slurm", "run", task, "--force", env=env, success=False)
                self.assertIn("Active consumers block replacement: c" if task == "a" else failed["name"], output)
                self.assertEqual(self.replacement_state(task, env), before)

        history.write_text(expired)
        self.assert_task_replaced(task, env, before)

    def test_unselected_failed_slurm_consumer_protects_producer(self):
        self.check_force_after_history_expires("a")

    def test_replacing_selected_failed_computation_after_slurm_history_expires(self):
        self.check_force_after_history_expires("c")

    def expire_after_planning(self, failed):
        # Planning gets the exact terminal row. The next accounting query loses it.
        (self.work / "slurm-observations-after-sacct.json").write_text(json.dumps({
            "sacct": {failed["id"]: {"missing": True}}}))

    def test_producer_rechecks_failed_slurm_consumer_before_replacement(self):
        env, failed = self.failed_slurm_consumer()
        before = self.replacement_state("a", env)
        self.expire_after_planning(failed)
        output = self.cli("-b", "slurm", "run", "a", "--force", env=env, success=False)
        self.assertRegex(output, r"Task a\s+Run\s+")
        self.assertIn(failed["name"], output)
        self.assertEqual(self.replacement_state("a", env), before)

        (self.work / "slurm-observations.json").unlink()
        self.assert_task_replaced("a", env, before)

    def failed_slurm_completion_with_results(self):
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"compaction_fault": "error-before-consolidating"}))
        self.cli("-b", "slurm", "run", "a", env={**env, "GWFLOW_TEST_SLURM_JOB_FAULT": "a__gwflow_complete"})
        self.settle()
        before = self.replacement_state("a", env)
        self.assertEqual(before["output"][1], b"a")
        failed, = (job for job in map(json.loads, before["submissions"].splitlines())
                   if job["name"].startswith("a__gwflow_complete__"))
        return env, failed, before

    def test_selected_task_rechecks_failed_slurm_submission_before_replacing_results(self):
        env, failed, before = self.failed_slurm_completion_with_results()
        workflow = self.work / "workflow.py"
        for flags in (("--force",), ()):
            with self.subTest(flags=flags):
                if not flags:
                    workflow.write_text(workflow.read_text().replace("printf a", "printf changed"))
                self.expire_after_planning(failed)
                output = self.cli("-b", "slurm", "run", "a", *flags, env=env, success=False)
                self.assertRegex(output, r"Task a\s+Run\s+")
                self.assertIn(failed["name"], output)
                self.assertEqual(self.replacement_state("a", env), before)
                (self.work / "slurm-observations.json").unlink()
        self.assert_task_replaced("a", env, before)

    def test_resuming_replacement_rechecks_the_previous_attempts_failed_slurm_submission(self):
        env, failed, before = self.failed_slurm_completion_with_results()
        interrupted = subprocess.run(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "before_removal", "a",
             "-b", "slurm", "run", "a", "--force"], cwd=self.work, env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(interrupted.returncode, 92, interrupted.stdout + interrupted.stderr)
        selected = self.replacement_state("a", env)
        self.assertNotEqual(selected["attempt"], before["attempt"])
        self.assertEqual(selected["output"], before["output"])
        (self.work / "slurm-observations.json").write_text(json.dumps({"sacct": {failed["id"]: {"missing": True}}}))
        for flags in (("--dry-run",), ()):
            output = self.cli("-b", "slurm", "run", "a", *flags, env=env, success=False)
            self.assertIn(failed["name"], output)
            self.assertEqual(self.replacement_state("a", env), selected)
        (self.work / "slurm-observations.json").unlink()
        self.assertIn("Submitted 3 jobs across 1 Task.", self.cli("-b", "slurm", "run", "a", env=env))
        self.settle()
        self.assertEqual(self.replacement_state("a", env)["attempt"], selected["attempt"])

    def gated_replacement(self, backend, env, task, arguments, observations, *, phase="gate_before_removal", when_held=None):
        with Client.connect(get_socket_path(self.work)) as client:
            worker_jobs = set(client.status())
        with subprocess.Popen(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), phase, task,
             "-b", backend, "run", *arguments], cwd=self.work, env=env, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True,
        ) as process:
            try:
                self.wait_for((self.work / "frontend-held").exists)
                (self.work / "slurm-observations.json").write_text(json.dumps(observations))
                if when_held:
                    when_held()
            finally:
                (self.work / "frontend-release").touch()
            stdout, stderr = process.communicate(timeout=30)
        self.assertNotEqual(process.returncode, 0, stdout + stderr)
        self.assertNoSubmissions(stdout + stderr)
        with Client.connect(get_socket_path(self.work)) as client:
            self.assertEqual(set(client.status()), worker_jobs)
        return stdout + stderr

    def test_slurm_recovers_pending_replacement_with_permanently_missing_accounting(self):
        self.check_pending_replacement_recovery("slurm", "before_recovery_record", 112)

    def test_local_recovers_pending_replacement_with_permanently_missing_accounting(self):
        self.check_pending_replacement_recovery("local", "after_recovery_record", 113)

    def test_pending_replacement_does_not_resolve_an_expired_superseded_submission(self):
        first_run = shlex.quote(str(self.work / "first-run"))
        self.configure_workflow(producer_prefixes={"a": f"if ! test -f {first_run}; then touch {first_run}; exit 7; fi; "})
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "a", env=env)
        self.settle()
        failed = next(job for job in map(json.loads, (self.work / "slurm-submitted.jsonl").read_text().splitlines())
                      if job["name"].startswith("a__compute__"))
        self.cli("-b", "slurm", "run", "a", env=env)
        self.settle()
        before = self.replacement_state("a", env)
        self.assertEqual(before["output"][1], b"a")
        completion = [job for job in map(json.loads, before["submissions"].splitlines())
                      if job["name"].startswith("a__gwflow_complete__")][-1]
        self.gated_replacement("slurm", env, "a", ["--force", "a"],
                               {"squeue": {completion["id"]: {"state": "RUNNING"}}})
        (self.work / "slurm-observations.json").write_text(json.dumps({"sacct": {failed["id"]: {"missing": True}}}))
        selected = self.replacement_state("a", env)
        self.assertIn("No unresolved submissions", self.cli("-b", "slurm", "recover", "a", env=env))
        self.assertEqual(self.replacement_state("a", env), selected)
        self.assertIn("Submitted 3 jobs across 1 Task", self.cli("-b", "slurm", "run", "a", env=env))
        self.settle()

    def check_pending_replacement_recovery(self, backend, phase, code):
        env, failed, before = self.failed_slurm_completion_with_results()
        expired = {"sacct": {failed["id"]: {"missing": True}}}
        refused = self.gated_replacement(backend, env, "a", ["--force", "a"], expired)
        self.assertIn(failed["name"], refused)
        selected = self.replacement_state("a", env)
        self.assertNotEqual(selected["attempt"], before["attempt"])
        self.assertEqual(selected["output"], before["output"])
        self.assertEqual(selected["submissions"], before["submissions"])
        history = self.work / "slurm-observations.json"
        previous = next((self.work / ".gwf/gwflow").glob("owners/*/tasks/a/attempts/" + before["attempt"]))
        archive = {path: path.read_bytes() for path in previous.rglob("*.json")}
        with Client.connect(get_socket_path(self.work)) as client:
            worker_jobs = set(client.status())
        for flags in ([], ["--force"]):
            output = self.cli("-b", backend, "run", "a", *flags, env=env, success=False)
            self.assertIn(failed["name"], output)
            self.assertIn(f"gwflow --backend {backend} recover a", output)
            self.assertEqual(self.replacement_state("a", env), selected)

        interrupted = subprocess.run(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), phase, "a",
             "-b", backend, "recover", "a"], cwd=self.work, env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(interrupted.returncode, code, interrupted.stdout + interrupted.stderr)
        report = self.cli("-b", backend, "recover", "a", env=env)
        self.assertIn("Resolved submission " + failed["name"] if code == 112 else "No unresolved submissions", report)
        receipt = read_record(record_path(self.work, "a", "*/" + failed["name"].rsplit("__", 1)[-1] + "/recovery.json"))
        self.assertEqual(receipt["submission"], failed["name"])
        self.assertEqual(receipt["attempt"], selected["attempt"])
        self.assertEqual(receipt["source_attempt"], before["attempt"])
        self.assertEqual(receipt["assertion"], "whole-task-inactive")
        self.assertEqual(self.replacement_state("a", env), selected)
        self.assertEqual({path: path.read_bytes() for path in previous.rglob("*.json")}, archive)
        with Client.connect(get_socket_path(self.work)) as client:
            self.assertEqual(set(client.status()), worker_jobs)

        sibling = next(job for job in map(json.loads, selected["submissions"].splitlines())
                       if job["name"].startswith("a__compute__"))
        for job in (failed, sibling):
            history.write_text(json.dumps({**expired, "squeue": {job["id"]: {"state": "RUNNING"}}}))
            for arguments in (("recover", "a"), ("run", "a")):
                refused = self.cli("-b", backend, *arguments, env=env, success=False)
                self.assertIn(job["name"], refused)
                self.assertEqual(self.replacement_state("a", env), selected)
        history.write_text(json.dumps(expired))
        self.assertIn("Submitted 3 jobs across 1 Task", self.cli("-b", backend, "run", "a", env=env))
        self.settle()
        after = self.replacement_state("a", env)
        self.assertEqual(after["attempt"], selected["attempt"])
        self.assertEqual(after["output"][1], b"a")
        self.assertNoSubmissions(self.cli("-b", backend, "run", "a", env=env))

    def test_slurm_rechecks_previous_completion_after_selecting_the_new_attempt(self):
        self.check_previous_completion_after_selection("slurm", "local")

    def test_local_rechecks_previous_completion_after_selecting_the_new_attempt(self):
        self.check_previous_completion_after_selection("local", "slurm")

    def check_previous_completion_after_selection(self, backend, resume_backend):
        env, failed, before = self.failed_slurm_completion_with_results()
        active = {"squeue": {failed["id"]: {"state": "COMPLETING"}}}
        refused = self.gated_replacement(backend, env, "a", ["--force", "a"], active)
        self.assertIn(failed["name"], refused)
        selected = self.replacement_state("a", env)
        self.assertNotEqual(selected["attempt"], before["attempt"])
        self.assertEqual(selected["output"], before["output"])
        self.assertEqual(selected["submissions"], before["submissions"])
        history = self.work / "slurm-observations.json"
        history.unlink()
        (self.work / "slurm-observations-after-second-sacct.json").write_text(json.dumps(
            {"sacct": {failed["id"]: {"missing": True}}}))
        resumed = self.cli("-b", resume_backend, "run", "a", env=env, success=False)
        self.assertIn(failed["name"], resumed)
        self.assertNoSubmissions(resumed)
        self.assertEqual(self.replacement_state("a", env), selected)
        history.unlink()
        resumed = self.cli("-b", "slurm", "run", "a", env=env)
        self.assertIn("Submitted 3 jobs across 1 Task", resumed)
        self.settle()
        after = self.replacement_state("a", env)
        self.assertEqual(after["attempt"], selected["attempt"])
        self.assertEqual(after["output"][1], b"a")
        self.assertNoSubmissions(self.cli("-b", "slurm", "run", "a", env=env))

    def test_local_rechecks_unselected_consumer_before_removing_changed_producer_results(self):
        self.check_changed_producer_consumer("local")

    def test_slurm_rechecks_unselected_consumer_before_removing_changed_producer_results(self):
        self.check_changed_producer_consumer("slurm")

    def check_changed_producer_consumer(self, backend):
        env, failed = self.failed_slurm_consumer()
        before = self.replacement_state("a", env)
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("printf a", "printf changed"))
        active = {"squeue": {failed["id"]: {"state": "RUNNING"}}}
        refused = self.gated_replacement(backend, env, "a", ["a"], active)
        self.assertIn("Active consumers block replacement: c", refused)
        selected = self.replacement_state("a", env)
        self.assertEqual(selected["output"], before["output"])
        self.assertEqual(selected["submissions"], before["submissions"])
        history = self.work / "slurm-observations.json"
        history.write_text(json.dumps({"sacct": {failed["id"]: {"missing": True}}}))
        unresolved = self.cli("-b", "slurm", "run", "a", env=env, success=False)
        self.assertIn(failed["name"], unresolved)
        self.assertEqual(self.replacement_state("a", env), selected)
        self.assertIn("No unresolved submissions", self.cli("-b", backend, "recover", "a", env=env))
        refused = self.cli("-b", backend, "run", "a", env=env, success=False)
        self.assertIn("Active consumers block replacement: c", refused)
        self.assertIn(failed["name"], refused)
        self.assertIn(f"gwflow --backend {backend} recover c", refused)
        self.assertEqual(self.replacement_state("a", env), selected)
        self.assertIn(failed["name"], self.cli("-b", "local", "recover", "c", env=env))
        resumed = self.cli("-b", "local", "run", "a", env=env)
        self.assertIn("Submitted 3 jobs across 1 Task", resumed)
        self.settle()
        self.assertEqual(self.replacement_state("a", env)["output"][1], b"changed")
        self.assertNoSubmissions(self.cli("-b", "local", "run", "a", env=env))

    def test_later_task_in_replacement_batch_gets_its_own_final_observation(self):
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "a", "b", env=env)
        self.finish()
        before = self.replacement_state("b", env)
        completion, = (job for job in map(json.loads, before["submissions"].splitlines())
                       if job["name"].startswith("b__gwflow_complete__"))
        active = {"squeue": {completion["id"]: {"state": "COMPLETING"}}}
        refused = self.gated_replacement("slurm", env, "b", ["--force", "a", "b"], active)
        self.assertIn(completion["name"], refused)
        self.assertFalse((self.work / "results/a/result.txt").exists())
        after = self.replacement_state("b", env)
        self.assertEqual(after["output"], before["output"])
        self.assertEqual(after["submissions"], before["submissions"])

    def test_late_check_includes_consumer_that_has_selected_an_unready_replacement(self):
        env, failed = self.failed_slurm_consumer()
        interrupted = subprocess.run(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "before_removal", "c",
             "-b", "slurm", "run", "--force", "c"], cwd=self.work, env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(interrupted.returncode, 92, interrupted.stdout + interrupted.stderr)
        before = self.replacement_state("a", env)
        refused = self.gated_replacement("local", env, "a", ["--force", "a"],
                                         {"squeue": {failed["id"]: {"state": "RUNNING"}}})
        self.assertIn("Active consumers block replacement: c", refused)
        after = self.replacement_state("a", env)
        self.assertEqual(after["output"], before["output"])
        self.assertEqual(after["submissions"], before["submissions"])

    def test_replacement_preserves_results_if_input_disappears_during_the_final_query(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("empty_task(inputs=[])", "empty_task(inputs=['input.txt'])", 1))
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "a", env=env)
        self.finish()
        before = self.replacement_state("a", env)
        # Withdraw the ordinary input in the first accounting query after the
        # new attempt's current pointer has been published and the gate released.
        wrapper_dir = self.work / "accounting-wrapper"
        wrapper_dir.mkdir()
        wrapper = wrapper_dir / "sacct"
        original = shlex.quote(shutil.which("sacct", path=env["PATH"]))
        wrapper.write_text(f'#!/bin/sh\ncd {shlex.quote(str(self.work))} || exit 1\n'
                           'if test -f frontend-release && test -f input.txt; then mv input.txt input-offline; fi\n'
                           f'exec {original} "$@"\n')
        wrapper.chmod(0o700)
        env["PATH"] = str(wrapper_dir) + os.pathsep + env["PATH"]
        refused = self.gated_replacement("slurm", env, "a", ["--force", "a"], {})
        self.assertIn(str(self.work / "input.txt"), refused)
        self.assertTrue((self.work / "input-offline").exists())
        after = self.replacement_state("a", env)
        self.assertEqual(after["output"], before["output"])
        self.assertEqual(after["submissions"], before["submissions"])

    def test_consumer_bound_to_an_older_producer_generation_does_not_block_replacement(self):
        env, _ = self.failed_slurm_consumer()
        earlier_admission = record_path(self.work, "c", "submissions/*/compute-intent.json")
        self.cli("-b", "slurm", "run", "a", "--force", env=env)
        self.settle()
        interrupted = subprocess.run(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "before_removal", "c",
             "-b", "slurm", "run", "--force", "c"], cwd=self.work, env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(interrupted.returncode, 92, interrupted.stdout + interrupted.stderr)
        remove_record(earlier_admission)
        before = self.replacement_state("a", env)
        self.assert_task_replaced("a", env, before)

    def test_selected_force_refreshes_consumers_even_with_identical_metadata(self):
        self.check_selected_force()

    def test_producer_identity_invalidates_consumers_with_command_tracking(self):
        self.configure(use_spec_hashes=True)
        self.check_selected_force()

    def check_selected_force(self):
        self.run_complete()
        before = self.attempts()
        result = self.work / "results/a/result.txt"
        info = result.stat()
        preview = self.cli("run", "--dry-run", "--force", "a")
        self.assertRegex(preview, r"Task a\s+Run\s+")
        self.assertNotRegex(preview, r"Task [bc]\s+")
        self.assertIn("remove previous retained results", preview)
        self.cli("run", "--force", "a", "--dry-run")
        self.assertEqual(self.attempts(), before)
        self.assertEqual(result.read_text(), "a")
        self.cli("run", "--force", "a")
        self.finish()
        self.assertEqual(self.attempts()["c"], before["c"])
        self.run_complete()
        after = self.attempts()
        self.assertNotEqual(after["a"], before["a"])
        self.assertEqual(after["b"], before["b"])
        self.assertNotEqual(after["c"], before["c"])
        self.assertEqual((result.stat().st_size, result.stat().st_mtime_ns), (info.st_size, info.st_mtime_ns))
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 2})

    def test_untracked_runtime_package_parameter_and_environment_need_force(self):
        self.configure(use_spec_hashes=True)
        package = self.work / "task_package.py"
        parameter = self.work / "hidden_parameter"
        environment = self.work / "runtime_environment"
        package.write_text("from pathlib import Path\nimport os, sys\nprint('v1', Path(sys.argv[1]).read_text(), os.environ['TASK_MODE'])\n")
        parameter.write_text("first")
        environment.write_text("export TASK_MODE=old\n")
        command = (f". {shlex.quote(str(environment))}; {shlex.quote(sys.executable)} "
                   f"{shlex.quote(str(package))} {shlex.quote(str(parameter))} > out.txt")
        (self.work / "workflow.py").write_text(
            TASK_FACTORY + "from gwflow import Task, Workflow\ngwf = Workflow()\n"
            "task = empty_task(inputs=[])\n"
            "target = task.target('compute', inputs=[], outputs=['out.txt'])\n"
            f"target << {command!r}\n"
            "task.retain('value', source=target.output('out.txt'), path='out.txt')\n"
            "gwf.task(task, alias='runtime')\n"
        )
        self.run_complete()
        result = self.work / "results/runtime/out.txt"
        self.assertEqual(result.read_text(), "v1 first old\n")
        package.write_text(package.read_text().replace("'v1'", "'version2'"))
        parameter.write_text("second")
        environment.write_text("export TASK_MODE=new\n")
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(result.read_text(), "v1 first old\n")
        self.cli("run", "--force", "runtime")
        self.finish()
        self.assertEqual(result.read_text(), "version2 second new\n")

    def interrupted_initialization(self, phase):
        self.run_complete()
        old = self.attempts()
        result = subprocess.run([sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), phase, "a", "run", "--force", "a"],
                                cwd=self.work, capture_output=True, text=True, timeout=30)
        self.assertIn(result.returncode, (92, 93, 94), result.stdout + result.stderr)
        pending = self.attempts()
        self.assertNotEqual(pending["a"], old["a"])
        self.cli("run")
        self.finish()
        self.assertEqual(self.attempts()["a"], pending["a"])
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 2})

    def test_initialization_before_result_removal_resumes_selected_attempt(self):
        self.interrupted_initialization("before_removal")

    def test_initialization_during_result_removal_resumes_selected_attempt(self):
        self.interrupted_initialization("during_removal")

    def test_ready_initialization_without_admissions_keeps_selected_attempt(self):
        self.interrupted_initialization("after_ready")

    def test_changed_input_metadata_starts_fresh_producer_and_consumer(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("empty_task(inputs=[])", "empty_task(inputs=['input.txt'])", 1))
        self.run_complete()
        before = self.attempts()
        source = self.work / "input.txt"
        info = source.stat()
        source.write_text("different size\n")
        os.utime(source, ns=(info.st_atime_ns, info.st_mtime_ns))
        self.assertRegex(self.cli("run", "--dry-run"), r"Task a\s+Run\s+")
        self.cli("run")
        self.finish()
        self.assertNotEqual(self.attempts()["a"], before["a"])
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 2})

    def test_rejected_admission_leaves_old_results_absent_and_resumes(self):
        self.run_complete()
        self.cli("-b", "recovery_fixture", "run", "--force", "a", env=self.inject(reject_before_admission=True), success=False)
        pending = self.attempts()
        self.assertFalse((self.work / "results/a").exists())
        self.assertEqual((self.work / "results/c/result.txt").read_text(), "a")
        self.assertEqual((self.work / "results/b/result.txt").read_text(), "b")
        self.cli("run")
        self.finish()
        self.assertEqual(self.attempts()["a"], pending["a"])
        self.assertEqual(self.attempts()["b"], pending["b"])
        self.assertNotEqual(self.attempts()["c"], pending["c"])
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 2})

    def test_invalid_force_selectors_preserve_previous_results(self):
        self.run_complete()
        before = self.attempts()
        for arguments in (("run", "--force-task", "a"), ("run", "--dry-run", "--force-task", "a"),
                          ("run", "--force", "missing"), ("run", "--force", "a__compute"),
                          ("run", "a", "missing*"), ("run", "--group", "anything"), ("run", "--no-deps")):
            with self.subTest(arguments=arguments):
                self.cli(*arguments, success=False)
                self.assertEqual(self.attempts(), before)
                self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")

    def test_active_consumer_prevents_forcing_producer_after_declaration_removal(self):
        self.run_complete()
        held, release = (self.work / name for name in ("held", "release"))
        workflow = self.work / "workflow.py"
        original = workflow.read_text()
        wait = f"touch {shlex.quote(str(held))}; while [ ! -e {shlex.quote(str(release))} ]; do sleep 0.025; done; "
        workflow.write_text(original.replace("echo c", wait + "echo c"))
        self.cli("run", "--force", "c")
        self.wait_for(held.exists)
        try:
            pending = self.attempts()["c"]
            self.assertIn("work blocks replacement", self.cli("run", "--force", "c", success=False))
            self.assertEqual(self.attempts()["c"], pending)
            workflow.write_text(original.split("task = empty_task(inputs=[a.outputs")[0])
            self.assertIn("Active consumers block replacement: c", self.cli("run", "--force", "a", success=False))
            self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")
            self.assertEqual(Counter((self.work / "trace").read_text().splitlines())["a"], 1)
        finally:
            release.touch()
        self.finish()

    def test_damaged_producer_results_defer_consumer_without_forcing(self):
        self.run_complete()
        before = self.attempts()
        (self.work / "results/a/result.txt").unlink()
        self.assertRegex(self.cli("run", "--dry-run"), r"Task c\s+Defer\s+")
        self.run_complete()
        self.assertEqual(self.attempts(), before)
        self.assertRegex(self.cli("run", "--dry-run"), r"Task c\s+Reuse\s+")
        self.assertTrue((self.work / "work/a").exists())
        self.assertEqual((self.work / "results/c/result.txt").read_text(), "a")

    def test_crash_before_initialization_intent_preserves_old_results(self):
        self.run_complete()
        before = self.attempts()
        result = subprocess.run([sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "before_initialization_intent", "a", "run", "--force", "a"],
                                cwd=self.work, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 91, result.stdout + result.stderr)
        self.assertEqual(self.attempts(), before)
        self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")
        self.cli("run", "--force", "a")
        self.finish()
        self.run_complete()
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 2})

    def test_first_initialization_interrupted_before_intent_can_restart(self):
        self.first_initialization_interrupted("before_initialization_intent", 91)

    def test_first_initialization_interrupted_before_selection_can_restart(self):
        self.first_initialization_interrupted("before_selection", 90)

    def first_initialization_interrupted(self, phase, code):
        result = subprocess.run([sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), phase, "a", "run"],
                                cwd=self.work, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, code, result.stdout + result.stderr)
        self.assertFalse((self.work / "results/a").exists())
        self.assertRegex(self.cli("run", "--dry-run"), r"Task a\s+Run\s+")
        self.cli("run")
        self.finish()
        self.assertEqual((self.work / "results/c/result.txt").read_text(), "a")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 1, "b": 1, "c": 1})

    def test_force_recreates_removed_work_root_before_removing_results(self):
        self.run_complete()
        before = self.attempts()
        shutil.rmtree(self.work / "work")
        self.assertRegex(self.cli("run", "--dry-run"), r"Task a\s+Reuse\s+")
        self.cli("run", "--force", "a", "--dry-run")
        self.assertFalse((self.work / "work").exists())
        self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")
        self.cli("run", "--force", "a")
        self.finish()
        self.run_complete()
        after = self.attempts()
        self.assertNotEqual(after["a"], before["a"])
        self.assertEqual(after["b"], before["b"])
        self.assertNotEqual(after["c"], before["c"])
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 2})

    def check_root_recreation_activity(self, key, *, resumed=False, uncertain=False):
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "a", "b", env=env)
        self.settle()
        book = self.work / ".gwf/gwflow"
        owner = book / "owner.json"
        before_owner = json.loads(owner.read_text())
        root = Path(before_owner["locations"][key])
        saved = self.work / "saved-root"
        root.rename(saved)
        results = saved if key == "results" else self.work / "results"
        work = saved if key == "work" else self.work / "work"
        protected = [results / name / "result.txt" for name in ("a", "b")]
        protected += list(work.glob("b/**/private.txt"))
        self.assertGreater(len(protected), 2)
        before_files = {path: (path.stat().st_ino, path.read_bytes()) for path in protected}
        pointers = {path: path.read_bytes() for path in book.glob("owners/*/tasks/*/current.json")}
        self.assertEqual(len(pointers), 2)
        submitted = self.work / "slurm-submitted.jsonl"
        before_jobs = submitted.read_bytes()
        blocker = next(job for job in map(json.loads, before_jobs.splitlines()) if job["name"].startswith("b__compute__"))
        args = ["a", "--force"]
        if resumed:
            interrupted = subprocess.run(
                [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "after_work_install",
                 "a", "-b", "slurm", "run", *args], cwd=self.work, env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(interrupted.returncode, 97, interrupted.stdout + interrupted.stderr)
            installed_intent = owner.read_bytes()

        live = {"name": blocker["name"], "state": "RUNNING"}
        history = {"name": "other-submission", "state": "COMPLETED"} if uncertain else live
        refused = self.gated_replacement("slurm", env, key, args,
            {"squeue": {blocker["id"]: live}, "sacct": {blocker["id"]: history}},
            phase="gate_resumed_root" if resumed else "gate_root_intent")
        self.assertIn(f"Cannot recreate {key} root", refused)
        self.assertIn(blocker["name"], refused)
        evidence = json.loads(owner.read_text())
        pending = evidence.pop(f"{key}_recreation")
        self.assertEqual(evidence, before_owner)
        source = Path(pending["source"])
        self.assertEqual(root.is_dir(), resumed)
        self.assertEqual(source.is_dir(), not resumed)
        self.assertEqual((root if resumed else source).stat().st_ino, pending["identity"]["inode"])
        if resumed:
            self.assertEqual(owner.read_bytes(), installed_intent)
        self.assertEqual({path: path.read_bytes() for path in pointers}, pointers)
        self.assertEqual({path: (path.stat().st_ino, path.read_bytes()) for path in protected}, before_files)
        self.assertEqual(submitted.read_bytes(), before_jobs)
        (self.work / "slurm-observations.json").unlink()
        self.assertIn("Submitted 3 jobs across 1 Task", self.cli("-b", "slurm", "run", *args, env=env))
        self.settle()
        self.assertEqual(json.loads(owner.read_text()), before_owner)
        self.assertEqual(root.stat().st_ino, pending["identity"]["inode"])
        self.assertFalse(source.exists())
        self.assertEqual((self.work / "results/a/result.txt").read_bytes(), b"a")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1})

    def test_work_root_install_checks_activity_outside_selection(self):
        self.check_root_recreation_activity("work")

    def test_results_root_install_checks_unresolved_activity(self):
        self.check_root_recreation_activity("results", uncertain=True)

    def test_staging_root_install_checks_activity_outside_selection(self):
        self.check_root_recreation_activity("staging")

    def test_resumed_work_root_install_rechecks_unresolved_activity(self):
        self.check_root_recreation_activity("work", resumed=True, uncertain=True)

    def test_completed_root_install_does_not_authorize_later_result_removal(self):
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "a", env=env)
        self.settle()
        before = self.replacement_state("a", env)
        job = next(item for item in map(json.loads, before["submissions"].splitlines())
                   if item["name"].startswith("a__compute__"))
        root = self.work / "work"
        root.rename(self.work / "saved-work")
        refused = self.gated_replacement("slurm", env, "a", ["--force", "a"],
                                         {"squeue": {job["id"]: {"state": "RUNNING"}}})
        self.assertIn(job["name"], refused)
        self.assertTrue(root.is_dir())
        self.assertNotIn("work_recreation", json.loads((self.work / ".gwf/gwflow/owner.json").read_text()))
        selected = self.replacement_state("a", env)
        self.assertNotEqual(selected["attempt"], before["attempt"])
        self.assertEqual(selected["output"], before["output"])
        self.assertEqual(selected["submissions"], before["submissions"])
        (self.work / "slurm-observations.json").unlink()
        self.assertIn("Submitted 3 jobs across 1 Task", self.cli("-b", "slurm", "run", "a", env=env))
        self.settle()
        self.assertEqual(self.replacement_state("a", env)["attempt"], selected["attempt"])
        self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")

    def test_resumed_root_install_refuses_unexplained_destination(self):
        self.run_complete()
        before = self.attempts()
        root = self.work / "work"
        root.rename(self.work / "saved-work")
        interrupted = subprocess.run(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "before_work_install",
             "a", "run", "--force", "a"], cwd=self.work, capture_output=True, text=True, timeout=30)
        self.assertEqual(interrupted.returncode, 96, interrupted.stdout + interrupted.stderr)
        owner = self.work / ".gwf/gwflow/owner.json"
        recorded = owner.read_bytes()
        root.mkdir()
        (root / "note.txt").write_text("unowned")
        refused = self.cli("run", "--force", "a", success=False)
        self.assertIn("Work-root recreation destination changed", refused)
        self.assertNoSubmissions(refused)
        self.assertEqual((root / "note.txt").read_text(), "unowned")
        self.assertEqual(owner.read_bytes(), recorded)
        self.assertEqual(self.attempts(), before)
        self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")
        root.rename(self.work / "unmanaged-work")
        self.cli("run", "--force", "a")
        self.finish()
        self.assertEqual(root.stat().st_ino, json.loads(recorded)["work_recreation"]["identity"]["inode"])

    def test_root_going_offline_defers_result_removal_until_guarded_recreation(self):
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "a", "b", env=env)
        self.settle()
        before = self.replacement_state("a", env)
        job = next(item for item in map(json.loads, before["submissions"].splitlines())
                   if item["name"].startswith("b__compute__"))
        root = self.work / "work"
        owner = self.work / ".gwf/gwflow/owner.json"
        recorded = owner.read_bytes()
        refused = self.gated_replacement("slurm", env, "a", ["--force", "a"],
            {"squeue": {job["id"]: {"state": "RUNNING"}}}, when_held=lambda: root.rename(self.work / "saved-work"))
        self.assertIn("Missing managed work root", refused)
        retry = self.cli("-b", "slurm", "run", "a", env=env, success=False)
        self.assertIn(job["name"], retry)
        self.assertFalse(root.exists())
        self.assertEqual(owner.read_bytes(), recorded)
        selected = self.replacement_state("a", env)
        self.assertEqual(selected["output"], before["output"])
        self.assertEqual(selected["submissions"], before["submissions"])
        (self.work / "slurm-observations.json").unlink()
        self.assertIn("Submitted 3 jobs across 1 Task", self.cli("-b", "slurm", "run", "a", env=env))
        self.settle()
        self.assertEqual(self.replacement_state("a", env)["attempt"], selected["attempt"])

    def test_missing_native_directory_rename_keeps_root_recreation_pending(self):
        self.run_complete()
        root = self.work / "work"
        root.rename(self.work / "saved-work")
        result = subprocess.run(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "rename_error_EINVAL",
             "a", "run", "--force", "a"], cwd=self.work, capture_output=True, text=True, timeout=30)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("atomic no-replace directory rename", result.stderr)
        self.assertIn(str(root), result.stderr)
        self.assertNoSubmissions(result.stdout + result.stderr)
        pending = json.loads((self.work / ".gwf/gwflow/owner.json").read_text())["work_recreation"]
        self.assertEqual(Path(pending["source"]).stat().st_ino, pending["identity"]["inode"])
        self.assertFalse(root.exists())
        self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")

    def test_occupied_root_install_preserves_pending_directory_and_results(self):
        self.run_complete()
        root = self.work / "work"
        root.rename(self.work / "saved-work")
        # Model the filesystem refusing the exclusive installation. No other
        # process or concurrent filesystem mutation is needed for this check.
        result = subprocess.run(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "occupied_at_root_install",
             "a", "run", "--force", "a"], cwd=self.work, capture_output=True, text=True, timeout=30)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Managed destination already exists", result.stderr)
        self.assertNoSubmissions(result.stdout + result.stderr)
        owner = self.work / ".gwf/gwflow/owner.json"
        pending = json.loads(owner.read_text())["work_recreation"]
        self.assertEqual(Path(pending["source"]).stat().st_ino, pending["identity"]["inode"])
        self.assertFalse(root.exists())
        self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")
        self.run_complete("--force", "a")
        self.assertEqual(root.stat().st_ino, pending["identity"]["inode"])

    def test_root_going_offline_after_intent_blocks_first_admission(self):
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "a", env=env)
        self.settle()
        before = self.replacement_state("a", env)
        root = self.work / ".gwf/gwflow/staging"
        root.rename(self.work / "prior-staging")
        restored = self.work / "offline-staging"
        refused = self.gated_replacement("slurm", env, "b", ["b"], {}, phase="gate_admission_gwflow_prepare",
                                         when_held=lambda: root.rename(restored))
        self.assertIn("Missing managed staging root", refused)
        self.assertEqual(self.replacement_state("a", env), before)
        self.assertFalse(root.exists())
        restored.rename(root)
        self.assertIn("Submitted 3 jobs across 1 Task", self.cli("-b", "slurm", "run", "b", env=env))
        self.settle()
        self.assertEqual((self.work / "results/b/result.txt").read_text(), "b")

    def test_computation_retry_requires_its_workspace_at_admission(self):
        permit = shlex.quote(str(self.work / "retry-permitted"))
        self.configure_workflow(producer_prefixes={"a": f"if ! test -f {permit}; then touch {permit}; exit 7; fi; "})
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "a", "b", env=env)
        self.settle()
        before = self.replacement_state("b", env)
        root = self.work / "work"
        restored = self.work / "offline-work"
        refused = self.gated_replacement("slurm", env, "a", ["a"], {}, phase="gate_admission_compute",
                                         when_held=lambda: root.rename(restored))
        self.assertIn("Missing managed work root", refused)
        self.assertEqual(self.replacement_state("b", env), before)
        self.assertFalse(root.exists())
        restored.rename(root)
        self.assertIn("Submitted 2 jobs across 1 Task", self.cli("-b", "slurm", "run", "a", env=env))
        self.settle()
        self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")

    def check_earlier_computation_at_retry_admission(self, backend, blocking_local="compute", reported_state="R"):
        permit = shlex.quote(str(self.work / "retry-permitted"))
        self.configure_workflow(producer_prefixes={"a": f"if ! test -f {permit}; then touch {permit}; exit 7; fi; "})
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "a", "b", env=env)
        self.settle()
        if backend == "slurm_alias":
            package = self.work / "slurm_alias-1.dist-info"
            package.mkdir()
            (package / "entry_points.txt").write_text("[gwf.backends]\nslurm_alias = alias_backend:setup\n")
            (self.work / "alias_backend.py").write_text(
                "from gwflow.backends.slurm import ManagedSlurmBackend, ManagedSlurmOps\n"
                "def create(working_dir):\n"
                "    return ManagedSlurmBackend(working_dir, name='slurm', ops=ManagedSlurmOps(working_dir))\n"
                "setup = (create, -1)\n")
            env["PYTHONPATH"] = str(self.work)
        before = self.replacement_state("b", env)
        earlier = next(job for job in map(json.loads, before["submissions"].splitlines())
                       if job["name"].startswith(f"a__{blocking_local}__"))
        attempt = self.replacement_state("a", env)["attempt"]
        refused = self.gated_replacement(backend, env, "a", ["a"],
            {"squeue": {earlier["id"]: {"state": "RUNNING", "reported_state": reported_state}}}, phase="gate_admission_compute")
        self.assertIn(earlier["name"], refused)
        self.assertEqual(self.replacement_state("b", env), before)
        self.assertFalse((self.work / "results/a/result.txt").exists())
        (self.work / "slurm-observations.json").unlink()
        for flag in ("frontend-held", "frontend-release"):
            (self.work / flag).unlink()
        outage = self.work / "squeue-error"
        unavailable = self.gated_replacement(backend, env, "a", ["a"], {}, phase="gate_admission_compute",
                                              when_held=outage.touch)
        self.assertIn("Controlled scheduler query failure", unavailable)
        outage.unlink()
        self.assertEqual(self.replacement_state("b", env), before)
        self.assertIn("Submitted 2 jobs across 1 Task", self.cli("-b", backend, "run", "a", env=env))
        self.settle()
        self.assertEqual(self.replacement_state("a", env)["attempt"], attempt)
        self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")

    def test_slurm_retry_rechecks_earlier_computation_after_intent_publication(self):
        self.check_earlier_computation_at_retry_admission("slurm")

    def test_local_retry_rechecks_earlier_slurm_computation_after_intent_publication(self):
        self.check_earlier_computation_at_retry_admission("local")

    def test_retry_rechecks_still_selected_completion_before_computation_admission(self):
        self.check_earlier_computation_at_retry_admission("local", "gwflow_complete")

    def test_staging_out_completion_blocks_computation_retry(self):
        self.check_earlier_computation_at_retry_admission("slurm", "gwflow_complete", reported_state="SO")

    def test_registered_slurm_adapter_observes_earlier_computation_at_retry_admission(self):
        self.check_earlier_computation_at_retry_admission("slurm_alias")

    def test_running_local_plugin_submission_overrides_archived_terminal_state_at_retry(self):
        held, release = (self.work / name for name in ("compute-held", "compute-release"))
        gate = f"touch {shlex.quote(str(held))}; while ! test -f {shlex.quote(str(release))}; do sleep .05; done; "
        self.configure_workflow(producer_prefixes={"a": gate})
        self.cli("-b", "recovery_fixture", "run", "a", env=self.inject(record_acceptances=True))
        self.wait_for(held.exists)
        accepted = self.work / "backend-acceptances.jsonl"
        before = accepted.read_bytes()
        jobs = [json.loads(row) for row in before.splitlines()]
        compute, = (job for job in jobs if job["name"].startswith("a__compute__"))
        completion, = (job for job in jobs if job["name"].startswith("a__gwflow_complete__"))
        env = self.inject(record_acceptances=True, submission_states={compute["name"]: "FAILED", completion["name"]: "CANCELLED"})
        try:
            refused = self.cli("-b", "recovery_fixture", "run", "a", "--details", env=env, success=False)
            self.assertIn(compute["name"], refused)
            self.assertNoSubmissions(refused)
            self.assertEqual(accepted.read_bytes(), before)
            current, = json.loads(self.cli_result("status", "a", "--json", "--details").stdout)["tasks"]
            self.assertEqual({job["submission_name"] for job in current["jobs"]}, {job["name"] for job in jobs})
            self.assertFalse((self.work / "results/a/result.txt").exists())
        finally:
            release.touch()
            self.settle()
        self.assertNoSubmissions(self.cli("run", "a"))
        self.assertEqual((self.work / "trace").read_text().splitlines(), ["a"])
        self.assertEqual((self.work / "results/a/result.txt").read_bytes(), b"a")

    def test_retry_uses_the_local_directory_of_the_admitting_plugin(self):
        permit = shlex.quote(str(self.work / "retry-permitted"))
        self.configure_workflow(producer_prefixes={"a": f"if ! test -f {permit}; then touch {permit}; exit 7; fi; "})
        scheduler = self.work / "worker"
        scheduler.mkdir()
        shutil.copyfile(self.work / "workflow.py", scheduler / "workflow.py")
        self.start_worker(working_dir=scheduler)
        self.stop_worker(self.worker)
        env = self.inject(scheduler_directory="worker")
        self.cli("-b", "recovery_fixture", "run", "a", env=env)

        def settled():
            with Client.connect(get_socket_path(scheduler)) as client:
                states = client.status()
            return states and all(state not in (LocalStatus.RUNNING, LocalStatus.SUBMITTED) for state in states.values())

        self.wait_for(settled)
        retry = self.cli("-b", "recovery_fixture", "run", "a", "--details", env=env)
        self.assertIn("Submitted 2 jobs across 1 Task", retry)
        self.wait_for(settled)
        self.assertEqual((self.work / "results/a/result.txt").read_bytes(), b"a")
        self.assertIn("Reuse", self.cli("-b", "recovery_fixture", "run", "a", "--dry-run", env=env))

    def test_work_root_recreation_interruptions_preserve_results_and_restart(self):
        self.run_complete()
        for phase, code in (("before_work_recreation", 95), ("before_work_install", 96), ("after_work_install", 97)):
            with self.subTest(phase=phase):
                before = self.attempts()
                shutil.rmtree(self.work / "work")
                result = subprocess.run([sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), phase, "a", "run", "--force", "a"],
                                        cwd=self.work, capture_output=True, text=True, timeout=30)
                self.assertEqual(result.returncode, code, result.stdout + result.stderr)
                self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")
                self.assertEqual(self.attempts(), before)
                self.cli("run", "--force", "a")
                self.finish()
                self.run_complete()
                self.assertNotEqual(self.attempts()["a"], before["a"])
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 4, "b": 1, "c": 4})

    def test_changed_pending_structure_selects_another_fresh_attempt(self):
        self.run_complete()
        result = subprocess.run([sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "before_removal", "a", "run", "--force", "a"],
                                cwd=self.work, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 92, result.stdout + result.stderr)
        pending = self.attempts()["a"]
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("a = gwf.task", "task.retain('extra', source=target.output('private.txt'), path='extra.txt')\na = gwf.task"))
        self.cli("run")
        self.finish()
        self.assertNotEqual(self.attempts()["a"], pending)
        self.assertEqual((self.work / "results/a/extra.txt").read_text(), "a")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 2})

    def test_result_symlink_substitution_cannot_redirect_initialization_removal(self):
        self.run_complete()
        outside = self.work / "outside"
        outside.mkdir()
        (outside / "result.txt").write_text("untouched")
        process = subprocess.Popen([sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "gate_before_removal", "a", "run", "--force", "a"],
                                   cwd=self.work, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            self.wait_for(lambda: (self.work / "frontend-held").exists())
            (self.work / "results/a").rename(self.work / "owned-results-away")
            (self.work / "results/a").symlink_to(outside, target_is_directory=True)
        finally:
            (self.work / "frontend-release").touch()
            stdout, stderr = process.communicate(timeout=30)
        self.assertNotEqual(process.returncode, 0, stdout + stderr)
        self.assertEqual((outside / "result.txt").read_text(), "untouched")
        self.assertEqual((self.work / "owned-results-away/result.txt").read_text(), "a")
        self.assertTrue((self.work / "results/a").is_symlink())

    def test_unknown_result_ownership_blocks_all_requested_removal(self):
        self.run_complete()
        manifest = record_path(self.work, "b", "operations/*/manifest.json")
        original = read_record(manifest)
        missing_metadata = {key: value for key, value in original.items() if key != "outputs"}
        for contents in ({}, missing_metadata):
            with self.subTest(contents=contents):
                write_record(manifest, contents)
                self.assertIn("ownership", self.cli("run", "--force", success=False))
                for name, expected in (("a", "a"), ("b", "b"), ("c", "a")):
                    self.assertEqual((self.work / "results" / name / "result.txt").read_text(), expected)

    def test_force_all_and_repeatable_exact_task_selection(self):
        self.run_complete()
        self.cli("run", "--force")
        self.finish()
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 2, "c": 2})
        self.cli("run", "--force", "b", "b")
        self.finish()
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 3, "c": 2})

    def test_uncertain_submission_blocks_another_forced_attempt(self):
        self.run_complete()
        held, release = (self.work / name for name in ("held", "release"))
        workflow = self.work / "workflow.py"
        wait = f"touch {shlex.quote(str(held))}; while [ ! -e {shlex.quote(str(release))} ]; do sleep 0.025; done; "
        workflow.write_text(workflow.read_text().replace("echo a", wait + "echo a"))
        self.cli("-b", "recovery_fixture", "run", "--force", "a", env=self.inject(lose_tracking="a__compute"), success=False)
        self.wait_for(held.exists)
        try:
            pending = self.attempts(success=False)["a"]
            self.assertIn("unresolved submission", self.cli("run", "--force", "a", success=False))
            self.assertEqual(self.attempts(success=False)["a"], pending)
        finally:
            release.touch()
        self.settle()
        self.cli("run")
        self.settle()
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 2})

    def test_reordering_and_resources_reuse_but_retained_mapping_changes_refresh(self):
        workflow = self.work / "workflow.py"
        extra = ("extra = task.target('extra', inputs=[], outputs=['one.txt', 'two.txt'])\n"
                 "extra << 'printf one > one.txt; printf two > two.txt'\n"
                 "task.retain('extra', source=extra.output('one.txt'), path='extras/one.txt')\n")
        workflow.write_text(workflow.read_text().replace("a = gwf.task", extra + "a = gwf.task"))
        self.configure(use_spec_hashes=True)
        self.run_complete()
        before = self.attempts()
        workflow.write_text(workflow.read_text().replace("Workflow()", "Workflow(defaults={'cores': 2})").replace(
            "a = gwf.task", "extra.outputs.reverse()\ntask.targets = dict(reversed(list(task.targets.items())))\ntask.retained = dict(reversed(list(task.retained.items())))\na = gwf.task"))
        self.cli("run")
        self.assertEqual(self.attempts(), before)
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 1, "b": 1, "c": 1})
        workflow.write_text(workflow.read_text().replace("a = gwf.task", "task.retain('second', source=extra.output('two.txt'), path='extras/two.txt')\na = gwf.task"))
        self.cli("run")
        self.finish()
        self.assertEqual((self.work / "results/a/extras/two.txt").read_text(), "two")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 2})

    def test_command_changes_refresh_without_configuration(self):
        self.run_complete()
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("printf a >", "printf updated >"))
        self.cli("run")
        self.finish()
        self.assertEqual((self.work / "results/c/result.txt").read_text(), "updated")
        before = self.attempts()
        self.cli("run")
        self.assertEqual(self.attempts(), before)
        self.assertEqual((self.work / "results/c/result.txt").read_text(), "updated")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 2})
        self.cli("clean", "--delete")
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.attempts(), before)
        workflow.write_text(workflow.read_text().replace("printf updated >", "printf after_cleanup >"))
        self.run_complete()
        self.assertNotEqual(self.attempts()["a"], before["a"])
        self.assertEqual((self.work / "results/c/result.txt").read_text(), "after_cleanup")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 3, "b": 1, "c": 3})

    def test_disabling_tracking_refuses_work_and_explains_configuration_removal(self):
        self.run_complete()
        before = self.attempts()
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("printf a >", "printf changed >"))
        self.configure(use_spec_hashes=False)
        for arguments in (("run",), ("run", "--dry-run"), ("run", "--force"), ("status",)):
            with self.subTest(arguments=arguments):
                output = self.cli(*arguments, success=False)
                self.assertIn("command tracking is mandatory", output)
                self.assertIn("gwflow config unset use_spec_hashes", output)
                self.assertNoSubmissions(output)
                self.assertNotIn("Traceback", output)
                self.assertEqual((self.work / "results/a/result.txt").read_text(), "a")
        self.cli("config", "unset", "use_spec_hashes")
        self.assertEqual(self.attempts(), before)
        self.run_complete()
        self.assertEqual((self.work / "results/c/result.txt").read_text(), "changed")

    def test_failed_fresh_computation_does_not_restore_old_results(self):
        self.run_complete()
        workflow = self.work / "workflow.py"
        original = workflow.read_text()
        workflow.write_text(original.replace("printf a >", "exit 17; printf a >"))
        self.cli("run", "--force", "a")
        self.settle()
        self.assertFalse((self.work / "results/a").exists())
        self.assertEqual((self.work / "results/c/result.txt").read_text(), "a")
        self.assertEqual((self.work / "results/b/result.txt").read_text(), "b")
        workflow.write_text(original)
        self.cli("run")
        self.settle()
        self.assertEqual((self.work / "results/c/result.txt").read_text(), "a")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 3, "b": 1, "c": 2})

    def test_force_after_lost_acknowledgement_does_not_copy_old_admissions(self):
        self.cli("-b", "recovery_fixture", "run", env=self.inject(lose_ack="a__compute"), success=False)
        self.settle()
        self.cli("-b", "recovery_fixture", "run", "--force", "a", env=self.inject(reject_before_admission=True), success=False)
        self.cli("run")
        self.finish()
        self.assertEqual((self.work / "results/c/result.txt").read_text(), "a")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 2, "b": 1, "c": 1})
