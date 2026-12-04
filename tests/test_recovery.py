"""Operator assertions resolve current submissions through the installed CLI."""

from collections import Counter
from contextlib import contextmanager
import json
import shlex
import shutil
import subprocess
import sys

from gwf.backends.local import Client, get_socket_path

from record_fixtures import record_path, remove_record
from support import FIXTURES, LocalBackendTestCase
import test_graphs
import test_fresh
import test_local_resources
import test_managed_recovery
import test_planning_io
import test_transfer


class ActiveLocalRecoveryTests(LocalBackendTestCase):
    workers = 1
    inject = test_graphs.TaskGraphTests.inject
    gated = test_local_resources.LocalResourceTests.gated

    def configure_workflow(self):
        test_local_resources.LocalResourceTests.configure_workflow(self, cores=1)

    def worker_submissions(self):
        with Client.connect(get_socket_path(self.work)) as client:
            client.send("get_task_states")
            kind, response = client.recv()
        self.assertEqual(kind, "task_states")
        return {name: response["tasks"][job_id] for job_id, name in response["gwflow_submissions"].items()}

    def test_untracked_queued_submission_prevents_recovery_and_duplicate_admission(self):
        self.cli("run", "first")
        self.wait_for((self.work / "first-held").exists)
        result = self.cli_result("-b", "recovery_fixture", "run", "second", success=False,
                                 env=self.inject(lose_tracking="second__gwflow_prepare", record_acceptances=True))
        self.assertEqual(result.returncode, 93)
        accepted = json.loads((self.work / "backend-acceptances.jsonl").read_text())
        name = accepted["name"]
        before = self.worker_submissions()
        self.assertEqual(before[name], "SUBMITTED")
        records = self.work / ".gwf/gwflow"
        intents = set(records.rglob("admissions/*/intent.json"))
        self.assertNotIn(name, json.loads((self.work / ".gwf/local-backend-tracked.json").read_text()))
        intent = next(path for path in intents if json.loads(path.read_text())["submission"] == name)
        self.assertFalse(intent.with_name("ack.json").exists())

        output = self.cli("recover", "second", success=False)
        self.assertIn("queued or running submissions: " + name, output)
        self.assertEqual(list(records.rglob("recovery.json")), [])

        # Model a receipt written when the scheduler observation was unavailable.
        output = self.cli("-b", "recovery_fixture", "recover", "second",
                          env=self.inject(fail_status_prefix="second"))
        self.assertIn("Resolved submission " + name, output)
        for flags in (("--dry-run",), ()):
            output = self.cli("run", "second", *flags, success=False)
            self.assertNoSubmissions(output)
            self.assertNotRegex(output, r"Would submit [1-9]")
            self.assertIn(name, output)
        self.assertEqual(set(records.rglob("admissions/*/intent.json")), intents)
        self.assertEqual(self.worker_submissions(), before)

        (self.work / "first-release").touch()
        self.settle()
        (self.work / "second-release").touch()
        self.run_complete("second")
        self.assertEqual((self.work / "results/second/out").read_text(), "done")
        self.assertIn("Reuse", self.cli("run", "second", "--dry-run"))

    def test_running_sibling_prevents_recovery_of_unconfirmed_completion(self):
        self.cli("-b", "recovery_fixture", "run", "second", success=False,
                 env=self.inject(reject_prefix="second__gwflow_complete"))
        self.wait_for((self.work / "second-held").exists)
        active = next(name for name, state in self.worker_submissions().items()
                      if name.startswith("second__compute__") and state == "RUNNING")
        tracking_path = self.work / ".gwf/local-backend-tracked.json"
        tracking = json.loads(tracking_path.read_text())
        del tracking[active]
        tracking_path.write_text(json.dumps(tracking))

        output = self.cli("recover", "second", success=False)
        self.assertIn("queued or running submissions: " + active, output)
        self.assertEqual(list((self.work / ".gwf/gwflow").rglob("recovery.json")), [])
        (self.work / "second-release").touch()
        self.settle()
        self.assertIn("Resolved submission second__gwflow_complete__", self.cli("recover", "second"))
        self.run_complete("second")
        self.assertEqual((self.work / "results/second/out").read_text(), "done")


class OperatorRecoveryTests(LocalBackendTestCase):
    configure_workflow = test_graphs.TaskGraphTests.configure_workflow
    settle = test_graphs.TaskGraphTests.settle
    inject = test_graphs.TaskGraphTests.inject
    launch = test_managed_recovery.ManagedCoordinationTests.launch
    slurm_environment = test_graphs.TaskGraphTests.slurm_environment

    def hold_local_computation(self, *, working_dir=None):
        release = self.work / "release"
        self.addCleanup(release.touch)
        trace = self.work / "trace"
        self.configure_workflow(working_dir=working_dir or self.work, right_command=(
            f"echo right >> {shlex.quote(str(trace))}; "
            f"while [ ! -e {shlex.quote(str(release))} ]; do sleep 0.025; done; "
            f"test ! -e {shlex.quote(str(self.work / 'fail-right'))} || exit 7; printf right > same.txt"))
        self.cli("run", "sample")
        self.wait_for(lambda: trace.exists() and set(trace.read_text().splitlines()) == {"left", "right"})
        task = json.loads(self.cli_result("status", "sample", "--json", "--details").stdout)["tasks"][0]
        return {job["name"]: job["submission_name"] for job in task["jobs"]}

    @contextmanager
    def disconnected_local_scheduler(self):
        socket = get_socket_path(self.work)
        hidden = socket.with_suffix(".offline")
        socket.rename(hidden)
        try:
            yield hidden, socket
        finally:
            if hidden.exists():
                hidden.rename(socket)

    def slurm_run_after_reconnect(self, env):
        # Planning can use the assertion. Admission sees the live worker again.
        with self.disconnected_local_scheduler() as (hidden, socket):
            result, = test_planning_io.PlanningObservationTests.scenario(
                self, [["-b", "slurm", "run", "sample"]],
                [{"pass": 0, "after": "planned", "rename": {str(hidden): str(socket)}}], env=env)
        return result

    def test_admitting_local_scheduler_vetoes_recovery_from_other_schedulers(self):
        submissions = self.hold_local_computation()
        other = self.work / "other"
        other.mkdir()
        workflow = other / "workflow.py"
        shutil.copyfile(self.work / "workflow.py", workflow)
        self.start_worker(working_dir=other)
        env = self.slurm_environment()
        for context in (("-b", "slurm"), ("-f", str(workflow), "-b", "local")):
            with self.subTest(context=context):
                output = self.cli(*context, "recover", "sample", env=env, success=False)
                self.assertIn("queued or running submissions", output)
                for job in ("sample__right", "sample__join", "sample__gwflow_complete"):
                    self.assertIn(submissions[job], output)
                self.assertFalse(list(self.work.rglob("recovery.json")))

    def test_log_history_uses_termination_receipts_when_local_workers_are_offline(self):
        self.run_complete()
        self.stop_worker(self.worker)
        env = self.slurm_environment()
        (self.work / "forgotten-slurm-history").touch()
        output = self.cli("-b", "slurm", "logs", "sample", "--history", "--details", env=env)
        self.assertIn("sample__right: complete", output)
        self.assertNotIn("could not connect to the scheduler", output)

    def test_slurm_retry_rechecks_recovered_local_submission_before_admission(self):
        submissions = self.hold_local_computation()
        held = submissions["sample__right"]
        env = self.slurm_environment()
        # Model a previous assertion made while the worker was unreachable.
        with self.disconnected_local_scheduler():
            recovered = self.cli("-b", "slurm", "recover", "sample", env=env)
            self.assertIn("Resolved submission " + held, recovered)
        attempt, = self.work.rglob("attempt.json")
        before = attempt.read_bytes()
        preview = self.cli("-b", "slurm", "run", "sample", "--dry-run", env=env, success=False)
        self.assertIn(held, preview)
        self.assertNotRegex(preview, r"Would submit [1-9]")

        result = self.slurm_run_after_reconnect(env)
        self.assertNotEqual(result["exit_code"], 0, result["output"])
        self.assertIn("Retry", result["output"])
        self.assertIn(held, result["output"])
        self.assertNoSubmissions(result["output"])
        self.assertFalse((self.work / "slurm-submitted.jsonl").exists())
        self.assertEqual(attempt.read_bytes(), before)
        trace = self.work / "trace"
        self.assertCountEqual(trace.read_text().splitlines(), ["left", "right"])

        failing = self.work / "fail-right"
        failing.touch()
        (self.work / "release").touch()
        self.settle()
        failing.unlink()
        self.cli("-b", "slurm", "run", "sample", env=env)
        self.settle()
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")
        self.assertCountEqual(trace.read_text().splitlines(), ["left", "right", "right", "join"])

    def test_foreign_job_with_same_public_name_and_reused_id_cannot_identify_local_submission(self):
        self.configure_workflow(right_command="exit 7")
        self.cli("run", "sample")
        self.settle()
        original = self.work / "original.py"
        (self.work / "workflow.py").rename(original)
        archive = next(path.parent for path in self.work.rglob("admissions/*/intent.json")
                       if "sample__right__" in json.loads(path.read_text())["submission"])
        submission = json.loads((archive / "intent.json").read_text())["submission"]
        # Lose the exact terminal receipt when the original scheduler restarts.
        self.stop_worker(self.worker)
        ledger = self.work / ".gwf/local-termination/records.json"
        records = json.loads(ledger.read_text())
        del records["submissions"][submission]
        ledger.write_text(json.dumps(records))
        self.worker = self.start_worker()
        other = self.work / "other-store"
        other.mkdir()
        decoy = self.hold_local_computation(working_dir=other)["sample__right"]
        self.assertNotEqual(decoy, submission)
        # Model the saved ID now belonging to that live, unrelated Submission.
        tracking = json.loads((self.work / ".gwf/local-backend-tracked.json").read_text())
        ack = archive / "ack.json"
        ack.write_text(json.dumps({**json.loads(ack.read_text()), "job_id": tracking[decoy]}))
        output = self.cli("-f", str(original), "-b", "slurm", "recover", "sample", env=self.slurm_environment())
        self.assertIn("Resolved 1 submission.", output)
        self.assertIn("Resolved submission " + submission, output)

    def test_slurm_continuation_rechecks_recovered_preparation_before_admission(self):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"gate_after_baseline": True}))
        self.addCleanup((self.work / "baseline-release").touch)
        submitter = subprocess.run(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "after_preparation_ack", "sample",
             "-b", "recovery_fixture", "run"], cwd=self.work, capture_output=True, text=True, timeout=30,
            env=self.inject(job_fault="sample__gwflow_prepare"))
        self.assertEqual(submitter.returncode, 110, submitter.stdout + submitter.stderr)
        self.wait_for((self.work / "baseline-held").exists)
        env = self.slurm_environment()
        with self.disconnected_local_scheduler():
            recovered = self.cli("-b", "slurm", "recover", "sample", env=env)
            self.assertIn("Resolved submission sample__gwflow_prepare__", recovered)
        result = self.slurm_run_after_reconnect(env)
        self.assertIn("Continue", result["output"])
        self.assertNotEqual(result["exit_code"], 0, result["output"])
        self.assertIn("sample__gwflow_prepare__", result["output"])
        self.assertFalse((self.work / "slurm-submitted.jsonl").exists())

    def interrupt_computation(self):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"crash_before_execution": True}))
        self.cli("-b", "recovery_fixture", "run",
                 env=self.inject(job_fault="sample__right", record_acceptances=True))
        self.settle()

    def test_unacknowledged_preparation_recovers_without_submitting_and_keeps_attempt(self):
        self.cli("-b", "recovery_fixture", "run", env=self.inject(reject_prefix="sample__gwflow_prepare"), success=False)
        for flags in ((), ("--force",), ("--dry-run",)):
            output = self.cli("run", *flags, success=False)
            self.assertIn("unresolved submission", output)
        before = self.task_attempts(success=False)["sample"]
        evidence = {path: path.read_bytes() for path in (self.work / ".gwf/gwflow").rglob("*.json")
                    if path.name != "record-state.json"}
        intent_path = next(path for path in evidence if path.name == "intent.json")
        intent = json.loads(evidence[intent_path])
        output = self.cli("--file", "workflow.py", "--backend", "local", "recover", "sample")
        self.assertIn("gwflow --file workflow.py --backend local run sample --dry-run", output)
        self.assertIn(intent["submission"], output)
        self.assertIn("Resolved", output)
        self.assertNoSubmissions(output)
        self.assertFalse((self.work / "trace").exists())
        self.assertEqual({path: path.read_bytes() for path in evidence}, evidence)
        self.assertIn("No unresolved submissions", self.cli("recover", "sample"))
        self.assertEqual(self.task_attempts()["sample"], before)
        self.run_complete()
        self.assertEqual(self.task_attempts()["sample"], before)
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"left": 1, "right": 1, "join": 1})
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")

    def test_recovery_accepts_unavailable_state_but_new_submissions_need_new_resolution(self):
        self.cli("-b", "recovery_fixture", "run", env=self.inject(reject_prefix="sample__gwflow_prepare"), success=False)
        environment = self.inject(fail_status_prefix="sample")
        self.assertIn("Resolved submission", self.cli("-b", "recovery_fixture", "recover", "sample", env=environment))
        self.assertNotIn("Blocked", self.cli("-b", "recovery_fixture", "run", "--dry-run", env=environment))
        self.cli("-b", "recovery_fixture", "run", env=self.inject(reject_prefix="sample__gwflow_prepare"), success=False)
        self.assertIn("unresolved submission", self.cli("run", success=False))
        self.assertIn("Resolved submission", self.cli("recover", "sample"))
        self.run_complete()
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")

    def test_recovery_accepts_unavailable_backend_connection(self):
        self.cli("-b", "recovery_fixture", "run", env=self.inject(reject_prefix="sample__gwflow_prepare"), success=False)
        self.stop_worker(self.worker)
        output = self.cli("recover", "sample")
        self.assertIn("Backend observations unavailable", output)
        self.assertIn("Resolved submission", output)
        self.assertFalse((self.work / "trace").exists())
        self.worker = self.start_worker()
        self.run_complete()
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")

    def test_offline_recovery_uses_exact_receipts_from_recorded_scheduler(self):
        data = self.work / "data"
        data.mkdir()
        self.configure_workflow(working_dir=data)
        self.run_complete()
        self.stop_worker(self.worker)
        self.assertEqual((data / "results/sample/result.txt").read_text(), "leftright")

        records = next((data / ".gwf/gwflow").rglob("record-state.json"))
        before = records.read_bytes()
        output = self.cli("recover", "sample")
        self.assertIn("Backend observations unavailable", output)
        self.assertIn("No unresolved submissions.", output)
        self.assertEqual(records.read_bytes(), before)

        # Recover from another workflow file that shares the same Task data.
        # Its scheduler has the exact receipt that the original one lost.
        workflow = data / "workflow.py"
        shutil.copyfile(self.work / "workflow.py", workflow)
        recorded_ledger_path = self.work / ".gwf/local-termination/records.json"
        decoy_ledger_path = data / ".gwf/local-termination/records.json"
        decoy_ledger_path.parent.mkdir()
        shutil.copyfile(recorded_ledger_path, decoy_ledger_path)
        ledger = json.loads(recorded_ledger_path.read_text())
        missing = next(name for name in ledger["submissions"] if name.startswith("sample__right__"))
        del ledger["submissions"][missing]
        recorded_ledger_path.write_text(json.dumps(ledger))
        output = self.cli("--file", str(workflow), "--backend", "local", "recover", "sample")
        self.assertIn("establish inactivity before using gwflow recover", output)
        self.assertIn("Resolved 1 submission.", output)
        self.assertIn(f"Resolved submission {missing}", output)

    def test_recovery_preserves_successful_siblings_and_records_every_unresolved_submission(self):
        self.interrupt_computation()
        before = self.task_attempts()["sample"]
        accepted = (self.work / "backend-acceptances.jsonl").read_bytes()
        evidence = {path: path.read_bytes() for path in (self.work / ".gwf/gwflow").rglob("*.json")
                    if path.name != "record-state.json"}
        environment = self.inject(job_states={"sample": "UNKNOWN"}, record_acceptances=True,
                                  record_cancellations=True)
        self.assertIn("unresolved submission", self.cli("-b", "recovery_fixture", "run", env=environment, success=False))
        result = self.cli_result("-b", "recovery_fixture", "recover", "sample", env=environment)
        output = result.stdout
        self.assertTrue(output.startswith("Task sample\n  Resolved 3 submissions.\n"), output)
        self.assertIn("Whole-Task inactivity asserted by the operator.", output)
        self.assertIn("Attempt: " + before, output)
        self.assertIn("No jobs submitted or canceled.", output)
        self.assertIn("Recovery does not establish successful computation.", output)
        self.assertNotIn("Resolved 3 submissions", result.stderr)
        self.assertEqual(output.count("Resolved submission"), 3, output)
        for local in ("right", "join", "gwflow_complete"):
            self.assertIn(f"sample__{local}__", output)
        self.assertNotIn("sample__left__", output)
        self.assertEqual({path: path.read_bytes() for path in evidence}, evidence)
        self.assertEqual((self.work / "backend-acceptances.jsonl").read_bytes(), accepted)
        self.assertFalse((self.work / "cancellation-requests.jsonl").exists())
        self.assertFalse((self.work / "results/sample/result.txt").exists())
        self.assertIn("Retry", self.cli("-b", "recovery_fixture", "run", "--dry-run", env=environment))
        self.assertIn("No unresolved submissions", self.cli("-b", "recovery_fixture", "recover", "sample", env=environment))
        self.cli("run")
        self.settle()
        self.assertEqual(self.task_attempts()["sample"], before)
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"left": 1, "right": 1, "join": 1})
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")

    def test_backend_close_failure_preserves_confirmed_recovery_receipts(self):
        self.interrupt_computation()
        accepted = (self.work / "backend-acceptances.jsonl").read_bytes()
        result = self.cli_result("-b", "recovery_fixture", "recover", "sample", success=False,
                                 env=self.inject(job_states={"sample": "UNKNOWN"}, fail_backend_close=True,
                                                 record_acceptances=True, record_cancellations=True))
        self.assertIn("Resolved 3 submissions.", result.stdout)
        self.assertIn("Recovery interrupted", result.stdout)
        self.assertNotIn("Resolution unconfirmed:", result.stdout)
        self.assertIn("injected backend close failure", result.stderr)
        records = list((self.work / ".gwf/gwflow").rglob("recovery.json"))
        self.assertEqual(len(records), 3)
        for path in records:
            self.assertIn("Resolved submission " + json.loads(path.read_text())["submission"], result.stdout)
        self.assertEqual((self.work / "backend-acceptances.jsonl").read_bytes(), accepted)
        self.assertFalse((self.work / "cancellation-requests.jsonl").exists())
        self.assertIn("No unresolved submissions", self.cli("-b", "recovery_fixture", "recover", "sample",
                                                          env=self.inject(job_states={"sample": "UNKNOWN"})))
        self.cli("run")
        self.settle()
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"left": 1, "right": 1, "join": 1})

    def test_whole_task_activity_refuses_recovery_even_for_a_successful_sibling(self):
        self.interrupt_computation()
        before = {path: path.read_bytes() for path in (self.work / ".gwf/gwflow").rglob("*.json")}
        for local in ("gwflow_prepare", "left", "right", "gwflow_complete"):
            for state in ("SUBMITTED", "RUNNING"):
                with self.subTest(local=local, state=state):
                    environment = self.inject(job_states={f"sample__{local}": state, "sample": "UNKNOWN"},
                                              record_cancellations=True)
                    output = self.cli("-b", "recovery_fixture", "recover", "sample", env=environment, success=False)
                    self.assertIn("whole-Task inactivity", output)
                    self.assertIn(f"sample__{local}__", output)
                    self.assertEqual({path: path.read_bytes() for path in before}, before)
                    self.assertEqual(set((self.work / ".gwf/gwflow").rglob("*.json")), set(before))
                    self.assertFalse((self.work / "cancellation-requests.jsonl").exists())
        self.cli("-b", "recovery_fixture", "recover", "sample", env=self.inject(job_states={"sample": "UNKNOWN"}))
        environment = self.inject(job_states={"sample__right": "RUNNING", "sample": "UNKNOWN"})
        self.assertIn("queued or running", self.cli("-b", "recovery_fixture", "recover", "sample", env=environment, success=False))
        self.assertIn("active work", self.cli("-b", "recovery_fixture", "run", "--force", env=environment, success=False))

    def test_recovered_old_submission_activity_blocks_reuse_replacement_and_cleanup(self):
        self.interrupt_computation()
        self.cli("-b", "recovery_fixture", "recover", "sample", env=self.inject(job_states={"sample": "UNKNOWN"}))
        records = [json.loads(path.read_text()) for path in (self.work / ".gwf/gwflow").rglob("recovery.json")]
        old_right = next(record["job"] for record in records if "__right__" in record["job"])
        self.cli("run")
        self.settle()
        attempt = self.task_attempts()["sample"]
        environment = self.inject(job_states={old_right: "RUNNING"})
        for arguments in (("run",), ("run", "--force"), ("run", "--force", "--dry-run")):
            output = self.cli("-b", "recovery_fixture", *arguments, env=environment, success=False)
            self.assertIn(old_right, output)
        self.assertIn(old_right, self.cli("-b", "recovery_fixture", "clean", "--delete", "sample", env=environment))
        self.assertEqual(self.task_attempts()["sample"], attempt)
        self.assertTrue((self.work / "work/sample" / attempt).exists())
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")

    def test_recovered_submission_with_missing_admission_archive_blocks_cleanup(self):
        self.interrupt_computation()
        self.cli("-b", "recovery_fixture", "recover", "sample", env=self.inject(job_states={"sample": "UNKNOWN"}))
        recovery = next(json.loads(path.read_text()) for path in self.work.rglob("recovery.json")
                        if "__right__" in path.read_text())
        self.cli("run")
        self.settle()
        archive = "admissions/" + recovery["admission"]
        for kind in ("intent", "ack", "outcome"):
            try:
                path = record_path(self.work, "sample", f"{archive}/{kind}.json")
            except StopIteration:
                continue
            remove_record(path)
        preview = self.cli("clean", "sample")
        self.assertIn("1 blocked", preview)
        self.assertIn(recovery["admission"], preview)

    def test_blocked_reports_explain_investigation_and_the_inactivity_assertion(self):
        self.cli("-b", "recovery_fixture", "run", env=self.inject(reject_prefix="sample__gwflow_prepare"), success=False)
        for arguments in (("status",), ("status", "sample", "--plain"),
                          ("run", "--dry-run"), ("run", "--force", "--plain")):
            with self.subTest(arguments=arguments):
                output = self.cli(*arguments, success=arguments[0] == "status")
                self.assertIn("sample__gwflow_prepare__", output)
                self.assertIn("Investigate", output)
                self.assertIn("whole-Task inactivity", output)
                self.assertIn("gwflow recover sample", output)
                self.assertNotIn("gwflow recover sample --plain", output)

    def test_multiple_unresolved_tasks_share_guidance_with_full_receipts_and_command_context(self):
        test_fresh.FreshAttemptTests.configure_workflow(self)
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"crash_before_execution": True}))
        self.cli("-b", "recovery_fixture", "run", "a", "b",
                 env=self.inject(job_fault_prefixes=["a__compute", "b__compute"], record_acceptances=True))
        self.settle()
        accepted = (self.work / "backend-acceptances.jsonl").read_bytes()
        submissions = [json.loads(line)["name"] for line in accepted.splitlines()
                       if "__gwflow_prepare__" not in json.loads(line)["name"]]
        evidence = {path: path.read_bytes() for path in (self.work / ".gwf/gwflow").rglob("*.json")}
        environment = self.inject(job_states={"a": "UNKNOWN", "b": "UNKNOWN"},
                                  record_acceptances=True, record_cancellations=True)
        context = ("--file", "workflow.py", "--backend", "recovery_fixture")
        for arguments in (("status",), ("status", "a", "b", "--plain"), ("run", "a", "b", "--dry-run")):
            with self.subTest(arguments=arguments):
                result = self.cli_result(*context, *arguments, env=environment, success=arguments[0] == "status")
                self.assertEqual(result.stdout.count("Investigate the scheduler and job logs."), 1, result.stdout)
                self.assertEqual(result.stdout.count("cancellation requests alone are insufficient"), 1)
                for name in ("a", "b"):
                    self.assertIn(f"Task {name}: unresolved submissions:", result.stdout)
                    self.assertIn(f"gwflow --file workflow.py --backend recovery_fixture recover {name}", result.stdout)
                for submission in submissions:
                    self.assertIn(submission, result.stdout)
                self.assertNotIn("Investigate the scheduler", result.stderr)
        self.assertEqual({path: path.read_bytes() for path in evidence}, evidence)
        self.assertEqual((self.work / "backend-acceptances.jsonl").read_bytes(), accepted)
        self.assertFalse((self.work / "cancellation-requests.jsonl").exists())
        for name in ("a", "b"):
            result = self.terminal_cli(*context, "recover", name, width=32, no_color=True, env=environment)
            text = " ".join(result.stdout.split())
            self.assertIn("Resolved 2 submissions.", text)
            self.assertIn("Whole-Task inactivity asserted by the operator.", text)
            self.assertIn(f"gwflow --file workflow.py --backend recovery_fixture run {name} --dry-run", text)
            for submission in submissions:
                if submission.startswith(name + "__"):
                    self.assertIn(submission, text)
        self.cli("run")
        self.settle()
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"a": 1, "b": 1, "c": 1})

    def test_lost_acknowledgement_and_tracking_recover_without_repeating_checked_work(self):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"crash_before_execution": True}))
        for index, loss in enumerate(("lose_ack", "lose_tracking"), 1):
            with self.subTest(loss=loss):
                self.cli("-b", "recovery_fixture", "run", "--force",
                         env=self.inject(job_fault="sample__right", **{loss: "sample__right"}), success=False)
                self.settle()
                environment = self.inject(job_states={"sample": "UNKNOWN"})
                self.assertIn("unresolved submission", self.cli("-b", "recovery_fixture", "run", env=environment, success=False))
                output = self.cli("-b", "recovery_fixture", "recover", "sample", env=environment)
                self.assertEqual(output.count("Resolved submission"), 1, output)
                self.assertIn("sample__right__", output)
                self.cli("run")
                self.settle()
                self.assertEqual(Counter((self.work / "trace").read_text().splitlines()),
                                 {"left": index, "right": index, "join": index})
                self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")


    def test_recovery_only_changes_current_attempt_and_accepts_removed_task(self):
        self.run_complete()
        previous = self.task_attempts()["sample"]
        history = {path: path.read_bytes() for path in (self.work / ".gwf/gwflow").rglob("*.json")
                   if previous in path.parts}
        self.assertTrue(history)
        self.cli("-b", "recovery_fixture", "run", "--force",
                 env=self.inject(reject_prefix="sample__gwflow_prepare"), success=False)
        current = self.task_attempts(success=False)["sample"]
        workflow = self.work / "workflow.py"
        declaration = workflow.read_text()
        workflow.write_text("from gwflow import Workflow\ngwf = Workflow()\n")
        output = self.cli("recover", "sample")
        self.assertIn(current, output)
        self.assertNotIn(previous, output)
        self.assertIn("Restore this Task's declaration", output)
        self.assertNotIn("gwflow run sample --dry-run", output)
        self.assertEqual({path: path.read_bytes() for path in history}, history)
        workflow.write_text(declaration)
        self.run_complete()
        self.assertEqual(self.task_attempts()["sample"], current)
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"left": 2, "right": 2, "join": 2})


    def interrupted_recovery(self, phase, code, recorded):
        self.interrupt_computation()
        attempt = self.task_attempts()["sample"]
        accepted = (self.work / "backend-acceptances.jsonl").read_bytes()
        evidence = {path: path.read_bytes() for path in (self.work / ".gwf/gwflow").rglob("*.json")
                    if path.name != "record-state.json"}
        environment = self.inject(job_states={"sample": "UNKNOWN"}, record_acceptances=True, record_cancellations=True)
        result = subprocess.run([sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), phase,
                                 "sample", "-b", "recovery_fixture", "recover", "sample"], cwd=self.work,
                                env=environment, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, code, result.stdout + result.stderr)
        self.assertEqual({path: path.read_bytes() for path in evidence}, evidence)
        resolutions = list((self.work / ".gwf/gwflow").rglob("recovery.json"))
        self.assertEqual(len(resolutions), recorded)
        self.assertEqual((self.work / "backend-acceptances.jsonl").read_bytes(), accepted)
        self.assertFalse((self.work / "cancellation-requests.jsonl").exists())
        if phase.startswith("recovery_second_write_"):
            self.assertIn("Recovery interrupted", result.stdout)
            self.assertIn("Resolved 1 submission.", result.stdout)
            self.assertEqual(result.stdout.count("Resolved submission"), 1)
            self.assertIn("Resolution unconfirmed:", result.stdout)
            self.assertIn("Attempt: " + attempt, result.stdout)
            self.assertIn("No jobs submitted or canceled.", result.stdout)
            self.assertNotIn("No unresolved submissions", result.stdout)
            for path in resolutions:
                self.assertIn(json.loads(path.read_text())["submission"], result.stdout)
            self.assertIn("injected recovery publication failure" if phase.endswith("error") else "Aborted", result.stderr)
        self.assertIn("unresolved submission", self.cli("-b", "recovery_fixture", "run", "--dry-run",
                                                       env=environment, success=False))
        output = self.cli("-b", "recovery_fixture", "recover", "sample", env=environment)
        self.assertEqual(output.count("Resolved submission"), 3 - recorded)
        self.cli("run")
        self.settle()
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"left": 1, "right": 1, "join": 1})
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")

    def test_interruption_before_recovery_publication_does_not_resolve_submissions(self):
        self.interrupted_recovery("before_recovery_record", 112, 0)

    def test_interruption_after_recovery_publication_only_resolves_recorded_submission(self):
        self.interrupted_recovery("after_recovery_record", 113, 1)

    def test_recovery_publication_failure_keeps_confirmed_and_uncertain_receipts(self):
        self.interrupted_recovery("recovery_second_write_error", 1, 1)

    def test_recovery_interruption_after_write_does_not_claim_unconfirmed_resolution(self):
        self.interrupted_recovery("recovery_second_write_interrupt", 1, 2)

    def test_recovery_serializes_with_other_frontend_operations(self):
        self.cli("-b", "recovery_fixture", "run", env=self.inject(reject_prefix="sample__gwflow_prepare"), success=False)
        first, first_output = self.launch("-b", "recovery_fixture", "recover", "sample",
                                          env=self.inject(hold_observation=True), filename="first-recovery")
        self.wait_for((self.work / "observation-held").exists)
        second, second_output = self.launch("recover", "sample", filename="second-recovery")
        try:
            self.wait_for(lambda: "Waiting" in second_output.read_text() or second.poll() is not None)
            self.assertIsNone(second.poll(), second_output.read_text())
        finally:
            (self.work / "observation-release").touch()
        first.wait(timeout=10)
        second.wait(timeout=10)
        self.assertEqual(first.returncode, 0, first_output.read_text())
        self.assertEqual(second.returncode, 0, second_output.read_text())
        self.assertEqual(first_output.read_text().count("Resolved submission"), 1)
        self.assertIn("No unresolved submissions", second_output.read_text())
        self.assertFalse((self.work / "trace").exists())

    def test_recovery_requires_one_exact_task_and_unstarted_task_is_a_noop(self):
        for arguments in ((), ("*",), ("missing",), ("sample__left",), ("sample", "another"),
                          ("sample", "--force"), ("sample", "--dry-run"), ("sample", "--reason", "inactive"),
                          ("sample", "--details"), ("sample", "--plain")):
            with self.subTest(arguments=arguments):
                self.cli("recover", *arguments, success=False)
                self.assertFalse((self.work / ".gwf/gwflow").exists())
        self.assertIn("no recorded attempt", self.cli("recover", "sample"))
        self.assertFalse((self.work / ".gwf/gwflow").exists())

    def test_recovery_does_not_bypass_changed_commands_or_inputs(self):
        workflow = self.work / "workflow.py"
        original = workflow.read_text().replace("empty_task(inputs=[])", "empty_task(inputs=['input.txt'])")
        workflow.write_text(original)
        self.interrupt_computation()
        attempt = self.task_attempts()["sample"]
        self.cli("-b", "recovery_fixture", "recover", "sample", env=self.inject(job_states={"sample": "UNKNOWN"}))
        workflow.write_text(original.replace("printf right", "printf changed"))
        self.assertIn("changed commands", self.cli("run", "--dry-run", "--details"))
        workflow.write_text(original)
        source = self.work / "input.txt"
        source.write_text("changed external input\n")
        self.assertIn("input metadata changed", self.cli("run", "--dry-run", "--details"))
        self.cli("run")
        self.settle()
        self.assertNotEqual(self.task_attempts()["sample"], attempt)
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"left": 2, "right": 1, "join": 1})


class FinishingRecoveryTests(LocalBackendTestCase):
    configure_workflow = test_transfer.TransferRecoveryTests.configure_workflow
    assert_results = test_transfer.TransferRecoveryTests.assert_results
    settle = test_transfer.TransferRecoveryTests.settle
    inject = test_transfer.TransferRecoveryTests.inject
    fault = test_transfer.TransferRecoveryTests.fault
    add_consumer = test_transfer.TransferRecoveryTests.add_consumer

    def test_recovered_old_consumer_submission_still_protects_producer_results(self):
        workflow = self.work / "workflow.py"
        producer_only = workflow.read_text()
        self.add_consumer()
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"crash_before_execution": True}))
        self.cli("-b", "recovery_fixture", "run", env=self.inject(job_fault="c__join"))
        self.settle()
        self.cli("-b", "recovery_fixture", "recover", "c", env=self.inject(job_states={"c": "UNKNOWN"}))
        records = [json.loads(path.read_text()) for path in (self.work / ".gwf/gwflow").rglob("recovery.json")]
        old_join = next(record["job"] for record in records if "c__join__" in record["job"])
        self.cli("run")
        self.settle()
        workflow.write_text(producer_only)
        environment = self.inject(job_states={old_join: "RUNNING"})
        for arguments in (("run", "a", "--force", "--dry-run"), ("run", "a", "--force")):
            self.assertIn("Active consumers block replacement: c",
                          self.cli("-b", "recovery_fixture", *arguments, env=environment, success=False))
        self.assert_results(self.work / "results/samples/a/report")
        self.assertEqual((self.work / "trace").read_text().splitlines(), ["compute", "consumer"])

    def test_recovery_finishes_prepared_results_and_interrupted_repair_without_computation(self):
        self.cli("-b", "recovery_fixture", "run", env=self.fault(crash_after_manifest=True))
        self.settle()
        attempt = self.task_attempts()["a"]
        environment = self.inject(job_states={"a__gwflow_complete": "UNKNOWN"})
        self.assertIn("unresolved submission", self.cli("-b", "recovery_fixture", "run", env=environment, success=False))
        self.assertIn("a__gwflow_complete__", self.cli("-b", "recovery_fixture", "recover", "a", env=environment))
        self.assertIn("Finish", self.cli("run", "--dry-run"))
        self.cli("run")
        self.settle()
        self.assertEqual(self.task_attempts()["a"], attempt)
        self.assert_results(self.work / "results/samples/a/report")
        (self.work / "results/samples/a/report/renamed.txt").unlink()
        self.cli("-b", "recovery_fixture", "run", env=self.fault(crash_during_copy=True))
        self.settle()
        environment = self.inject(job_states={"a__gwflow_complete": "UNKNOWN"})
        self.assertIn("unresolved submission", self.cli("-b", "recovery_fixture", "run", env=environment, success=False))
        self.cli("-b", "recovery_fixture", "recover", "a", env=environment)
        self.cli("run")
        self.settle()
        self.assertEqual(self.task_attempts()["a"], attempt)
        self.assert_results(self.work / "results/samples/a/report")
        self.assertEqual((self.work / "trace").read_text().splitlines(), ["compute"])

    def test_recovery_does_not_bypass_consumers_or_result_ownership(self):
        self.add_consumer()
        self.run_complete()
        result = self.work / "results/samples/a/report"
        (result / "renamed.txt").write_text("damaged result")
        self.cli("-b", "recovery_fixture", "run", "a", env=self.fault(crash_during_copy=True))
        self.settle()
        self.cli("-b", "recovery_fixture", "recover", "a",
                 env=self.inject(job_states={"a__gwflow_complete": "UNKNOWN"}))
        environment = self.inject(running_prefix="c")
        self.assertIn("Active consumers block replacement: c",
                      self.cli("-b", "recovery_fixture", "run", "a", env=environment, success=False))
        self.assertEqual((result / "renamed.txt").read_text(), "damaged result")
        outside = self.work / "unowned-results"
        outside.mkdir()
        (outside / "renamed.txt").write_text("unowned content")
        result.rename(self.work / "owned-results-away")
        result.symlink_to(outside, target_is_directory=True)
        self.cli("run", "a", success=False)
        self.assertEqual((outside / "renamed.txt").read_text(), "unowned content")
        self.assertTrue(result.is_symlink())
        self.assertEqual((self.work / "trace").read_text().splitlines(), ["compute", "consumer"])
