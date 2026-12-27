"""Exact Submission identity through installed CLI and scheduler commands."""

import json
from itertools import product
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
from typing import NamedTuple
from uuid import uuid4

from gwf.backends.local import Client, get_socket_path

from record_fixtures import read_record, record_path, write_record
from support import FIXTURES, LocalBackendTestCase
import test_graphs
import test_inspection
import test_planning_directories
import test_slurm_admission


class CleanupFiles(NamedTuple):
    workspace: Path
    source: Path
    result: Path


def recorded_cleanup(case, env, *args, backend="slurm"):
    log = case.work / "slurm-queries.jsonl"
    log.write_text("")
    output = case.cli("-b", backend, "clean", *args, env={**env, "GWFLOW_TEST_RECORD_SLURM_QUERIES": "1"})
    queries = list(map(json.loads, log.read_text().splitlines()))
    batches = [test_slurm_admission.accounting_ids(q) for q in queries if q["command"] == "sacct"]
    return output, [q["command"] for q in queries], batches


class SlurmCleanupTests(test_planning_directories.SubmissionFixture):
    slurm_environment = test_graphs.TaskGraphTests.slurm_environment
    slurm_records = test_slurm_admission.SlurmAdmissionTests.slurm_records
    tasks = 4

    def configure_workflow(self):
        self.write_workflow("printf done > value")

    def complete_workflow(self):
        self.environment = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=self.environment)
        self.finish()
        return self.slurm_records("submitted")

    def test_selected_preview_batches_only_selected_jobs(self):
        jobs = self.complete_workflow()
        selected = sorted(job["id"] for job in jobs if job["name"].startswith("task0__"))
        self.assertEqual(len(selected), 3)
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                output, calls, batches = recorded_cleanup(self, self.environment, "task0", backend=backend)
                self.assertIn("1 eligible", output)
                self.assertEqual(calls, ["squeue", "sacct"])
                self.assertEqual(batches, [selected])

    def test_full_preview_batches_all_selected_jobs_even_without_tracking(self):
        jobs = self.complete_workflow()
        expected = sorted(job["id"] for job in jobs)
        (self.work / ".gwf/slurm-backend-tracked.json").unlink()
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                output, calls, batches = recorded_cleanup(self, self.environment, backend=backend)
                self.assertIn("4 eligible", output)
                self.assertEqual(calls, ["squeue", "sacct"])
                self.assertEqual(batches, [expected])

    def test_work_deletion_refreshes_only_the_attempt_being_removed(self):
        jobs = self.complete_workflow()
        output, calls, batches = recorded_cleanup(self, self.environment, "--delete")
        self.assertIn("4 removed", output)
        # Preview, then each attempt before intent, workspace and staging.
        self.assertEqual(calls, ["squeue", "sacct"] * 13)
        self.assertEqual(batches[0], sorted(job["id"] for job in jobs))
        expected = [sorted(job["id"] for job in jobs if job["name"].startswith(f"task{i}__"))
                    for i in range(self.tasks)]
        self.assertCountEqual(batches[1:], expected * 3)


class SlurmIdentityTests(LocalBackendTestCase):
    configure_workflow = test_graphs.TaskGraphTests.configure_workflow
    slurm_environment = test_graphs.TaskGraphTests.slurm_environment
    snapshot = test_inspection.LifecycleInspectionTests.snapshot

    def declare_unstarted_task(self):
        with (self.work / "workflow.py").open("a") as stream:
            stream.write("other = empty_task(inputs=[])\n"
                         "other_job = other.target('work', inputs=[], outputs=['out'])\n"
                         "other_job << 'touch out'\n"
                         "other.retain('out', source=other_job.output('out'), path='out')\n"
                         "gwf.task(other, alias='other')\n")

    def held_submission(self, *, alias="sample", extra_task=False):
        held, release = self.work / "held", self.work / "release"
        self.configure_workflow(right_command=(
            f"touch {shlex.quote(str(held))}; "
            f"while [ ! -e {shlex.quote(str(release))} ]; do sleep 0.025; done; printf right > same.txt"))
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("alias='sample'", f"alias={alias!r}"))
        if extra_task:
            self.declare_unstarted_task()
        self.addCleanup(release.touch)
        self.environment = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=self.environment)
        self.wait_for(held.exists)
        return next(item for item in self.submissions() if item["name"].startswith(alias + "__right__"))

    def submissions(self):
        return list(map(json.loads, (self.work / "slurm-submitted.jsonl").read_text().splitlines()))

    def run_completed_slurm_task(self, env):
        self.cli("-b", "slurm", "run", env=env)
        self.finish()
        jobs = self.submissions()
        completion = next(job for job in jobs if "__gwflow_complete__" in job["name"])
        return jobs, completion

    def sample_attempt(self, env):
        status = self.cli_result("-b", "local", "status", "sample", "--json", env=env)
        return json.loads(status.stdout)["tasks"][0]["attempt_id"]

    def overrides(self, job, name, state="RUNNING"):
        (self.work / "slurm-observations.json").write_text(json.dumps({
            command: {job["id"]: {"name": name, "state": state}}
            for command in ("squeue", "sacct", "scancel")}))

    def requests(self):
        path = self.work / "slurm-cancelled.jsonl"
        return list(map(json.loads, path.read_text().splitlines())) if path.exists() else []

    def assert_recovery_veto(self, env, *jobs):
        receipts = {path: path.read_bytes() for path in self.work.rglob("recovery.json")}
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                output = self.cli("-b", backend, "recover", "sample", env=env, success=False)
                self.assertIn("queued or running submissions", output)
                for job in jobs:
                    self.assertIn(job["name"], output)
                self.assertEqual({path: path.read_bytes() for path in self.work.rglob("recovery.json")}, receipts)
        preview = self.cli("-b", "slurm", "run", "--dry-run", "--details", env=env, success=False)
        self.assertNotIn("Would submit", preview)

    def test_live_computation_and_completion_veto_recovery_when_accounting_fails(self):
        self.environment = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=self.environment)
        running = next(job for job in self.submissions() if "__right__" in job["name"])
        pending = next(job for job in self.submissions() if "__gwflow_complete__" in job["name"])
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {running["id"]: {"state": "RUNNING"}, pending["id"]: {"state": "PENDING"}}}))
        (self.work / "sacct-error").touch()
        self.assert_recovery_veto(self.environment, running, pending)
        (self.work / "sacct-error").unlink()
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {running["id"]: {"state": "RUNNING", "extra_rows": ["bad-id|R|other"]},
                       pending["id"]: {"state": "PENDING"}}}))
        self.assert_recovery_veto(self.environment, running, pending)

    def test_live_computation_vetoes_recovery_after_lost_acknowledgement(self):
        held, release = self.work / "held", self.work / "release"
        self.addCleanup(release.touch)
        self.configure_workflow(right_command=(
            f"touch {shlex.quote(str(held))}; "
            f"while [ ! -e {shlex.quote(str(release))} ]; do sleep 0.025; done; printf right > same.txt"))
        env = self.slurm_environment()
        env.pop("SQUEUE_STATES", None)
        env.pop("SQUEUE_PARTITION", None)
        output = self.cli("-b", "slurm", "run", success=False,
                          env={**env, "GWFLOW_TEST_SLURM_LOSE_ACK": "sample__right"})
        self.assertIn("lost Slurm acknowledgement", output)
        job = next(job for job in self.submissions() if "__right__" in job["name"])
        self.wait_for(held.exists)
        for filters in ({}, {"SQUEUE_STATES": "PENDING"}, {"SQUEUE_PARTITION": "other"}):
            with self.subTest(filters=filters):
                self.assert_recovery_veto({**env, **filters}, job)
                self.assertFalse(list(self.work.rglob("recovery.json")))
        # An earlier operator assertion cannot suppress a reappearing Submission.
        forgotten = self.work / "forgotten-slurm-history"
        forgotten.touch()
        self.assertIn(job["name"], self.cli("-b", "slurm", "recover", "sample", env=env))
        forgotten.unlink()
        self.assert_recovery_veto(env, job)

    def test_recycled_running_id_is_unresolved_and_never_cancelled(self):
        job = self.held_submission()
        self.overrides(job, "unrelated-same-user-job")
        output = self.cli("-b", "slurm", "cancel", "sample", "--details", env=self.environment, success=False)
        self.assertIn("Slurm Submission identity", output)
        requests = list(map(json.loads, (self.work / "slurm-cancelled.jsonl").read_text().splitlines()))
        self.assertNotIn(job["id"], [item["id"] for item in requests])
        self.assertTrue(requests, "independently identified queued siblings must still be requested")
        self.assertIn("unresolved submission", self.cli("-b", "slurm", "run", "--force", env=self.environment, success=False))
        status = self.cli("-b", "slurm", "status", "sample", "--json", env=self.environment)
        self.assertIn('"blocked"', status)
        self.assertIn('"submission_unresolved"', status)
        waiting = self.cli_result("-b", "slurm", "wait", "sample", "--timeout", "10",
                                  env=self.environment, success=False)
        self.assertEqual(waiting.returncode, 124)
        self.assertIn("unresolved", waiting.stdout + waiting.stderr)

    def fail_slurm_computation(self, *, lose_ack):
        permit = self.work / "permit-retry"
        trace = self.work / "trace"
        self.configure_workflow(right_command=(
            f"echo right >> {shlex.quote(str(trace))}; test -e {shlex.quote(str(permit))} || exit 7; "
            "printf right > same.txt"))
        env = self.slurm_environment()
        submit_env = {**env, "GWFLOW_TEST_SLURM_LOSE_ACK": "sample__right"} if lose_ack else env
        run = self.cli("-b", "slurm", "run", env=submit_env, success=not lose_ack)
        if lose_ack:
            self.assertIn("lost Slurm acknowledgement", run)
        test_graphs.TaskGraphTests.settle(self)
        original = next(job for job in self.submissions() if "__right__" in job["name"])
        permit.touch()
        return env, original

    def check_local_retry(self, *, lose_ack):
        env, original = self.fail_slurm_computation(lose_ack=lose_ack)
        trace = self.work / "trace"
        attempt, = self.work.rglob("attempt.json")
        before = attempt.read_bytes()
        with Client.connect(get_socket_path(self.work)) as client:
            original_jobs = client.status()
        outage = self.work / "slurm-query-error"
        if lose_ack:
            outage.touch()
            report = self.cli("-b", "local", "run", "--dry-run", env=env, success=False)
            self.assertIn(original["name"], report)
            report = self.cli("-b", "local", "recover", "sample", env=env)
            self.assertIn("Resolved submission " + original["name"], report)
            outage.unlink()
        self.overrides(original, original["name"], "COMPLETING")
        for flags in (("--dry-run",), ()):
            output = self.cli("-b", "local", "run", *flags, env=env, success=False)
            self.assertIn(original["name"], output)
            self.assertNoSubmissions(output)
        overrides = self.work / "slurm-observations.json"
        overrides.rename(self.work / "slurm-observations-after-squeue.json")
        output = self.cli("-b", "local", "run", env=env, success=False)
        self.assertIn(original["name"], output)
        self.assertNoSubmissions(output)
        self.assertEqual(attempt.read_bytes(), before)
        with Client.connect(get_socket_path(self.work)) as client:
            self.assertEqual(client.status(), original_jobs)
        self.assertCountEqual(trace.read_text().splitlines(), ["left", "right"])
        overrides.unlink()
        if lose_ack:
            outage.touch()  # The operator's assertion still covers the independently stopped job.
        self.cli("-b", "local", "run", env=env)
        test_graphs.TaskGraphTests.settle(self)
        self.assertCountEqual(trace.read_text().splitlines(), ["left", "right", "right", "join"])
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")

    def test_local_retry_waits_for_failed_slurm_computation_to_stop(self):
        self.check_local_retry(lose_ack=False)

    def test_local_retry_waits_for_failed_slurm_computation_after_lost_ack(self):
        self.check_local_retry(lose_ack=True)

    def assert_status_matches_preview(self, env, failed, *, action, reason_code):
        before = self.snapshot()
        admissions = self.submissions()
        with Client.connect(get_socket_path(self.work)) as client:
            worker_jobs = client.status()
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                result = self.cli_result("-b", backend, "status", "sample", "--json", env=env)
                report = json.loads(result.stdout)
                self.assertEqual(report["schema_version"], 1)
                task, = report["tasks"]
                self.assertEqual(self.snapshot(), before)
                self.assertEqual(task["next_action"], action)
                self.assertEqual(task["reason"]["code"], reason_code)
                if action == "blocked":
                    self.assertIn(failed["name"], task["reason"]["message"])
                else:
                    self.assertEqual(task["state"], "failed")
                preview = self.cli_result("-b", backend, "run", "sample", "--dry-run", "--details",
                                          env=env, success=action == "retry").stdout
                self.assertIn("Next action: " + action.title(), preview)
                self.assertIn(task["reason"]["message"].casefold(), preview.casefold())
                self.assertEqual(self.snapshot(), before)
                self.assertEqual(self.submissions(), admissions)
                with Client.connect(get_socket_path(self.work)) as client:
                    self.assertEqual(client.status(), worker_jobs)

    def test_status_and_preview_agree_after_failed_slurm_submission_loses_ack(self):
        env, failed = self.fail_slurm_computation(lose_ack=True)
        self.overrides(failed, failed["name"], "COMPLETING")
        self.assert_status_matches_preview(env, failed, action="blocked", reason_code="submission_unresolved")
        (self.work / "forgotten-slurm-history").touch()
        self.assert_status_matches_preview(env, failed, action="blocked", reason_code="submission_unresolved")
        self.assertIn("Resolved submission " + failed["name"], self.cli("-b", "slurm", "recover", "sample", env=env))
        self.assert_status_matches_preview(env, failed, action="retry", reason_code="jobs_require_retry")

    def test_status_and_preview_retry_acknowledged_terminal_slurm_failure(self):
        env, failed = self.fail_slurm_computation(lose_ack=False)
        self.assert_status_matches_preview(env, failed, action="retry", reason_code="jobs_require_retry")

    def work_snapshot(self, *paths):
        snapshot = {}
        for path in paths:
            stat = path.stat()
            snapshot[path] = (stat.st_dev, stat.st_ino, path.read_bytes() if path.is_file() else None)
        return snapshot

    def assert_cleanup_preserved(self, original):
        self.assertEqual(self.work_snapshot(*original), original)
        self.assertFalse(list(self.work.rglob("cleanup.json")))

    def failed_completion_cleanup(self, fault="error-before-consolidating"):
        env = self.slurm_environment()
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"compaction_fault": fault}))
        self.cli("-b", "slurm", "run", env={**env, "GWFLOW_TEST_SLURM_JOB_FAULT": "sample__gwflow_complete"})
        test_graphs.TaskGraphTests.settle(self)
        failed, = (job for job in self.submissions() if "__gwflow_complete__" in job["name"])
        workspace, = (self.work / "work/sample").iterdir()
        source, = workspace.rglob("committed/joined.txt")
        result = self.work / "results/sample/result.txt"
        self.assertEqual(source.read_bytes(), b"leftright")
        self.assertEqual(result.read_bytes(), b"leftright")
        return env, failed, CleanupFiles(workspace, source, result)

    def test_ordinary_cleanup_protects_failed_completion_until_recovery(self):
        env, failed, files = self.failed_completion_cleanup()
        original = self.work_snapshot(*files)
        history = self.work / "slurm-observations.json"
        expired = json.dumps({"sacct": {failed["id"]: {"missing": True}}})
        history.write_text(expired)
        for backend, flags in product(("slurm", "local"), ((), ("--delete",))):
            with self.subTest(backend=backend, flags=flags):
                report = self.cli("-b", backend, "clean", "sample", *flags, env=env, success=not flags)
                self.assertIn("Blocked — unresolved submission: " + failed["name"], report)
                self.assert_cleanup_preserved(original)

        self.assertIn("Resolved submission " + failed["name"], self.cli("-b", "local", "recover", "sample", env=env))
        self.assertIn("1 eligible", self.cli("-b", "local", "clean", "sample", env=env))
        self.overrides(failed, failed["name"], "RUNNING")
        report = self.cli("-b", "local", "clean", "sample", "--delete", env=env)
        self.assertIn("Kept — active work: " + failed["name"], report)
        self.assert_cleanup_preserved(original)

        history.write_text(expired)
        files.result.write_bytes(b"damaged")
        self.assertIn("keep work for retry or repair", self.cli("-b", "local", "clean", "sample", "--delete", env=env))
        self.assertEqual(files.source.read_bytes(), b"leftright")
        self.assertIn("1 removed", self.cli("-b", "local", "clean", "--attempt", files.workspace.name, "--delete", env=env))
        self.assertFalse(files.workspace.exists())
        self.assertEqual(files.result.read_bytes(), b"damaged")

    def test_ordinary_cleanup_rechecks_failed_completion_before_workspace_removal(self):
        env, failed, files = self.failed_completion_cleanup()
        original = self.work_snapshot(*files)
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                self.assertIn("1 eligible", self.cli("-b", backend, "clean", "sample", env=env))
                # Both the initial inspection and the start of deletion see
                # the exact terminal row. The workspace removal check loses it.
                (self.work / "slurm-observations-after-second-sacct.json").write_text(json.dumps({
                    "sacct": {failed["id"]: {"missing": True}}}))
                report = self.cli("-b", backend, "clean", "sample", "--delete", env=env, success=False)
                self.assertIn("after rechecking", report)
                self.assertIn("Blocked — unresolved submission: " + failed["name"], report)
                (self.work / "slurm-observations.json").unlink()
                self.assert_cleanup_preserved(original)

        moved = files.workspace.rename(self.work / "saved-workspace")
        files.workspace.mkdir()
        report = self.cli("-b", "slurm", "clean", "sample", "--delete", env=env, success=False)
        self.assertIn("Disposable directory ownership changed", report)
        files.workspace.rmdir()
        moved.rename(files.workspace)
        self.assert_cleanup_preserved(original)
        self.assertIn("1 removed", self.cli("-b", "slurm", "clean", "sample", "--delete", env=env))
        self.assertFalse(files.workspace.exists())
        self.assertEqual(files.result.read_bytes(), b"leftright")

    def check_repair_after_cleanup_recheck(self, *, queue_unavailable):
        env, failed, files = self.failed_completion_cleanup("error-during-deletion")
        original = self.work_snapshot(*files)
        if queue_unavailable:
            changed, contents = self.work / "squeue-error", ""
            diagnostic = "Controlled scheduler query failure"
        else:
            changed = self.work / "slurm-observations.json"
            contents = json.dumps({"sacct": {failed["id"]: {"missing": True}}})
            diagnostic = "Blocked — unresolved submission: " + failed["name"]
        release = self.work / "cleanup-release"
        with subprocess.Popen(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "gate_cleanup", "sample",
             "-b", "slurm", "clean", "sample", "--delete"],
            cwd=self.work, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ) as cleaner:
            try:
                self.wait_for((self.work / "cleanup-held").exists)
                changed.write_text(contents)
            finally:
                release.touch()
            stdout, stderr = cleaner.communicate(timeout=20)
        self.assertNotEqual(cleaner.returncode, 0, stdout + stderr)
        self.assertIn(diagnostic, stdout + stderr)
        self.assertEqual(self.work_snapshot(*original), original)
        changed.unlink()
        files.result.unlink()
        self.assertRegex(self.cli("-b", "slurm", "run", "sample", "--dry-run", env=env), r"Task sample\s+Repair\s+")

    def test_ordinary_cleanup_protects_repair_when_inactivity_changes_during_intent_publication(self):
        self.check_repair_after_cleanup_recheck(queue_unavailable=False)

    def test_ordinary_cleanup_protects_repair_when_queue_fails_during_intent_publication(self):
        self.check_repair_after_cleanup_recheck(queue_unavailable=True)

    def check_cleanup_after_directory_selection(self, *, explicit, missing_result=False):
        env, job, files = self.failed_completion_cleanup()
        original = self.work_snapshot(files.workspace, files.source) if missing_result else self.work_snapshot(*files)
        selection = ["--attempt", files.workspace.name] if explicit else ["sample"]
        backend = "local" if explicit else "slurm"
        with subprocess.Popen(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "gate_cleanup_path", "sample",
             "-b", backend, "clean", *selection, "--delete"],
            cwd=self.work, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ) as process:
            try:
                self.wait_for((self.work / "cleanup-held").exists)
                if missing_result:
                    files.result.unlink()
                else:
                    self.overrides(job, job["name"], "RUNNING")
            finally:
                (self.work / "cleanup-release").touch()
            stdout, stderr = process.communicate(timeout=30)
        self.assertIn("keep work for retry or repair" if missing_result else job["name"], stdout + stderr)
        self.assertEqual(process.returncode, 1 if explicit else 0, stdout + stderr)
        self.assertEqual(self.work_snapshot(*original), original)
        if not missing_result:
            (self.work / "slurm-observations.json").unlink()
            files.result.unlink()
        self.assertRegex(self.cli("-b", backend, "run", "sample", "--dry-run", env=env), r"Task sample\s+Repair\s+")
        self.assertIn("1 removed", self.cli("-b", backend, "clean", "--attempt", files.workspace.name, "--delete", env=env))
        self.assertFalse(files.workspace.exists())

    def test_ordinary_cleanup_rechecks_after_recording_the_directory_to_remove(self):
        self.check_cleanup_after_directory_selection(explicit=False)

    def test_explicit_cleanup_rechecks_after_recording_the_directory_to_remove(self):
        self.check_cleanup_after_directory_selection(explicit=True)

    def test_first_cleanup_path_refusal_preserves_repair_when_results_go_offline(self):
        self.check_cleanup_after_directory_selection(explicit=False, missing_result=True)

    def test_explicit_cleanup_protects_failed_slurm_work_until_recovery(self):
        env, failed = self.fail_slurm_computation(lose_ack=True)
        workspace, = (self.work / "work/sample").iterdir()
        sibling, = workspace.rglob("committed/same.txt")
        self.assertEqual(sibling.read_bytes(), b"left")
        staging, = workspace.rglob("staging")
        selection = ("clean", "--attempt", workspace.name)

        original = self.work_snapshot(workspace, sibling, staging)
        forgotten = self.work / "forgotten-slurm-history"
        forgotten.touch()
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                for flags in ((), ("--delete",)):
                    report = self.cli("-b", backend, *selection, *flags, env=env, success=not flags)
                    self.assertIn("Blocked — unresolved submission: " + failed["name"], report)
                    self.assertIn("Attempt: " + workspace.name, report)
                    self.assert_cleanup_preserved(original)

        recovery = self.cli("-b", "slurm", "recover", "sample", env=env)
        self.assertIn("Resolved submission " + failed["name"], recovery)
        forgotten.unlink()
        (self.work / "sacct-error").touch()
        for backend in ("slurm", "local"):
            self.assertIn("1 eligible", self.cli("-b", backend, *selection, env=env))
        self.overrides(failed, failed["name"], "RUNNING")
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                report = self.cli("-b", backend, *selection, "--delete", env=env, success=False)
                self.assertIn(failed["name"], report)
                self.assert_cleanup_preserved(original)
        forgotten.touch()
        (self.work / "sacct-error").unlink()
        self.assertIn("1 kept", self.cli("-b", "local", "clean", "sample", "--delete", env=env))
        (self.work / "sacct-error").touch()
        self.assertIn("1 removed", self.cli("-b", "local", *selection, "--delete", env=env))
        self.assertFalse(workspace.exists())

    def test_explicit_cleanup_rechecks_failed_slurm_transfer_before_deletion(self):
        env = self.slurm_environment()
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"gate_after_manifest": True}))
        self.cli("-b", "slurm", "run", env={**env, "GWFLOW_TEST_SLURM_JOB_FAULT": "sample__gwflow_complete"})
        self.wait_for((self.work / "manifest-held").exists)
        try:
            staged, = (self.work / ".gwf/gwflow/staging").rglob("result.txt")
            self.assertEqual(staged.read_bytes(), b"leftright")
            staged.write_bytes(b"interrupted transfer")
        finally:
            (self.work / "manifest-release").touch()
        test_graphs.TaskGraphTests.settle(self)
        failed = next(job for job in self.submissions() if "__gwflow_complete__" in job["name"])
        workspace, = (self.work / "work/sample").iterdir()
        source, = workspace.rglob("committed/joined.txt")
        original = self.work_snapshot(workspace, source, staged.parent.parent, staged.parent, staged)
        selection = ("clean", "--attempt", workspace.name)
        history = self.work / "slurm-observations.json"
        for backend, transition in product(("slurm", "local"), ("after-sacct", "after-second-sacct")):
            with self.subTest(backend=backend, transition=transition):
                self.assertIn("1 eligible", self.cli("-b", backend, *selection, env=env))
                # Accounting confirms failure for the initial inspection and
                # loses the exact Submission before the deletion check.
                (self.work / f"slurm-observations-{transition}.json").write_text(json.dumps({
                    "sacct": {failed["id"]: {"missing": True}}}))
                report = self.cli("-b", backend, *selection, "--delete", env=env, success=False)
                self.assertIn("after rechecking", report)
                self.assertIn("Blocked — unresolved submission: " + failed["name"], report)
                self.assert_cleanup_preserved(original)
                history.unlink()

        self.assertIn("1 kept", self.cli("-b", "slurm", "clean", "sample", "--delete", env=env))
        self.assertIn("1 removed", self.cli("-b", "slurm", *selection, "--delete", env=env))
        self.assertFalse(workspace.exists())
        self.assertFalse(staged.parent.parent.exists())

    def test_explicit_cleanup_retains_exact_observations_from_successful_accounting_batches(self):
        env, failed = self.fail_slurm_computation(lose_ack=False)
        workspace, = (self.work / "work/sample").iterdir()
        selection = ("clean", "--attempt", workspace.name)
        tracking = self.work / ".gwf/slurm-backend-tracked.json"
        tracked = json.loads(tracking.read_text())
        # A long retry archive, with IDs available through tracking alone.
        # Unrelated tracking entries would never exercise the second batch.
        selected = record_path(self.work, "sample", "submissions/*/gwflow_prepare-intent.json")
        intent = read_record(selected)
        archive = selected.parents[2] / "admissions"
        outcome = read_record(archive / intent["admission"] / "outcome.json")
        earlier = []
        for _ in range(1024):
            token = uuid4().hex
            name = intent["job"] + "__" + token
            earlier.append(name)
            for filename, record in (("intent", intent), ("outcome", outcome)):
                write_record(archive / token / f"{filename}.json", {**record, "admission": token, "submission": name})

        def partial_outages():
            # Place the outage before and after the Task's five-digit IDs.
            for first_id, unavailable in ((100000000, 100000000), (20000, 21023)):
                expired = {name: str(first_id + i) for i, name in enumerate(earlier)}
                tracking.write_text(json.dumps({**tracked, **expired}))
                yield {**env, "GWFLOW_TEST_SACCT_ERROR_JOB": str(unavailable)}

        self.assertFalse(list(self.work.rglob("recovery.json")))
        for outage in partial_outages():
            for backend in ("slurm", "local"):
                with self.subTest(backend=backend, unavailable=outage["GWFLOW_TEST_SACCT_ERROR_JOB"], state="terminal"):
                    report, calls, batches = recorded_cleanup(self, outage, *selection[1:], backend=backend)
                    self.assertIn("1 eligible", report)
                    self.assertEqual(calls, ["squeue", "sacct", "sacct"])
                    self.assertEqual(list(map(len, batches)), [1024, len(tracked)])
                    self.assertNotEqual(failed["id"] in batches[0], outage["GWFLOW_TEST_SACCT_ERROR_JOB"] in batches[0])

        history = self.work / "slurm-observations.json"
        history.write_text(json.dumps({"sacct": {failed["id"]: {"missing": True}}}))
        self.assertIn(failed["name"], self.cli("-b", "slurm", "recover", "sample", env=env))
        history.write_text(json.dumps({"sacct": {failed["id"]: {"state": "RUNNING"}}}))
        for outage in partial_outages():
            for backend in ("slurm", "local"):
                with self.subTest(backend=backend, unavailable=outage["GWFLOW_TEST_SACCT_ERROR_JOB"], state="active"):
                    report = self.cli("-b", backend, *selection, "--delete", env=outage, success=False)
                    self.assertIn("Blocked — active work: " + failed["name"], report)
                    self.assertTrue(workspace.exists())
                    self.assertFalse(list(self.work.rglob("cleanup.json")))

    def test_recycled_id_cannot_resolve_failed_submission_before_operator_recovery(self):
        env, original = self.fail_slurm_computation(lose_ack=False)
        for state in ("RUNNING", "COMPLETED"):
            self.overrides(original, "unrelated-job", state)
            for backend in ("slurm", "local"):
                report = self.cli("-b", backend, "run", "--dry-run", env=env, success=False)
                self.assertIn(original["name"], report)
        (self.work / "slurm-query-error").touch()
        report = self.cli("-b", "slurm", "recover", "sample", env=env)
        self.assertIn("Resolved submission " + original["name"], report)
        self.cli("-b", "local", "run", env=env)
        test_graphs.TaskGraphTests.settle(self)
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")

    def test_controller_rechecks_full_name_after_observation(self):
        job = self.held_submission()
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "scancel": {job["id"]: {"name": "replacement-after-observation"}}}))
        result = self.cli_result("-b", "slurm", "cancel", "sample", "--details", env=self.environment, success=False)
        self.assertIn("No active jobs match ALL job filters", result.stdout + result.stderr)
        self.assertNotIn(job["id"], [item["id"] for item in self.requests()])
        self.assertTrue(self.requests())
        for request in self.requests():
            self.assertIn("--ctld", request["args"])
            self.assertIn("--name=" + request["name"], request["args"])

    def test_numeric_terminal_cache_does_not_hide_foreign_terminal_jobs(self):
        job = self.held_submission()
        cache = self.work / ".gwf/slurm-backend-status-cache.json"
        for state, value in (("COMPLETED", 3), ("FAILED", 4), ("CANCELLED", 5)):
            with self.subTest(state=state):
                self.overrides(job, "foreign-terminal-job", state)
                cache.write_text(json.dumps({job["id"]: value}))
                output = self.cli("-b", "slurm", "cancel", "sample", "--dry-run", env=self.environment, success=False)
                self.assertIn("Slurm Submission identity", output)
                self.assertFalse(self.requests())
                output = self.cli("-b", "slurm", "run", "--force", env=self.environment, success=False)
                self.assertIn("unresolved submission", output)
                attempt = re.search(r"attempt ([0-9a-f]{32})", self.cli(
                    "-b", "slurm", "logs", "sample", "--details", env=self.environment)).group(1)
                self.assertIn("Cleanup refused", self.cli("-b", "slurm", "clean", "--attempt", attempt,
                              "--delete", env=self.environment, success=False))

    def test_checked_completion_with_live_submission_protects_work_and_results(self):
        env = self.slurm_environment()
        run = self.cli("-b", "slurm", "run", success=False,
                       env={**env, "GWFLOW_TEST_SLURM_LOSE_ACK": "sample__gwflow_complete"})
        self.assertIn("lost Slurm acknowledgement", run)
        self.finish()
        jobs = self.submissions()
        completion = next(job for job in jobs if "__gwflow_complete__" in job["name"])
        self.overrides(completion, completion["name"], "COMPLETING")

        preview = self.cli("-b", "slurm", "clean", "sample", env=env)
        self.assertIn("unresolved submission: " + completion["name"], preview)
        task = json.loads(self.cli_result("-b", "slurm", "status", "sample", "--json", env=env).stdout)["tasks"][0]
        workspace = self.work / "work/sample" / task["attempt_id"]
        result = self.work / "results/sample/result.txt"
        self.assertEqual(result.read_bytes(), b"leftright")
        self.assertTrue(workspace.is_dir())

        deletion = self.cli("-b", "slurm", "clean", "sample", "--delete", env=env, success=False)
        self.assertIn("unresolved submission: " + completion["name"], deletion)
        for options in (["--dry-run"], []):
            forced = self.cli("-b", "slurm", "run", "sample", "--force", *options, env=env, success=False)
            self.assertIn(completion["name"], forced)
            self.assertNoSubmissions(forced)
        self.assert_recovery_veto(env, completion)
        current = json.loads(self.cli_result("-b", "slurm", "status", "sample", "--json", env=env).stdout)["tasks"][0]
        self.assertEqual(current["attempt_id"], task["attempt_id"])
        self.assertEqual(self.submissions(), jobs)
        self.assertTrue(workspace.is_dir())
        self.assertEqual(result.read_bytes(), b"leftright")

        # The initial inspection sees an idle queue. The exact Submission is
        # present in the independent scheduler snapshot taken before deletion.
        overrides = self.work / "slurm-observations.json"
        overrides.rename(self.work / "slurm-observations-after-squeue.json")
        recheck = self.cli("-b", "slurm", "clean", "sample", "--delete", env=env, success=False)
        self.assertIn("after rechecking", recheck)
        self.assertIn(completion["name"], recheck)
        self.assertTrue(workspace.is_dir())

        overrides.unlink()
        self.cli("-b", "slurm", "clean", "sample", "--delete", env=env)
        self.assertFalse(workspace.exists())
        self.assertEqual(result.read_bytes(), b"leftright")

    def test_signaling_and_unknown_live_completion_protect_checked_work(self):
        env = self.slurm_environment()
        jobs, completion = self.run_completed_slurm_task(env)
        attempt = self.sample_attempt(env)
        workspace = self.work / "work/sample" / attempt
        result = self.work / "results/sample/result.txt"
        overrides = self.work / "slurm-observations.json"
        for state in ("SI", "UNRECOGNIZED"):
            with self.subTest(state=state):
                # Accounting still shows completed. Only the live row reports this state.
                overrides.write_text(json.dumps({"squeue": {completion["id"]: {
                    "state": "RUNNING", "reported_state": state}}}))
                preview = self.cli("-b", "slurm", "clean", "sample", env=env)
                self.assertRegex(preview, r"(active work|unresolved submission): " + re.escape(completion["name"]))
                # Whole-Task cleanup skips active work but fails for unresolved activity.
                active = "active work: " + completion["name"] in preview
                forced = self.cli("-b", "slurm", "run", "--force", "--dry-run", "sample", env=env, success=False)
                self.assertIn(completion["name"], forced)
                self.assertNotIn("Would submit", forced)
                for command, succeeds in ((("clean", "--delete"), active), (("run", "--force"), False)):
                    report = self.cli("-b", "slurm", *command, "sample", env=env, success=succeeds)
                    self.assertIn(completion["name"], report)
                    # Planning sees an idle queue, then the live row returns before removal.
                    overrides.rename(self.work / "slurm-observations-after-squeue.json")
                    report = self.cli("-b", "slurm", *command, "sample", env=env, success=succeeds)
                    self.assertIn(completion["name"], report)
                self.assertTrue(workspace.is_dir())
                self.assertEqual(result.read_bytes(), b"leftright")
                self.assertEqual(self.sample_attempt(env), attempt)
                self.assertEqual(self.submissions(), jobs)

        self.overrides(completion, "unrelated-job", "RUNNING")
        self.assertIn("1 removed", self.cli("-b", "slurm", "clean", "--delete", "sample", env=env))
        self.assertFalse(workspace.exists())
        self.assertEqual(result.read_bytes(), b"leftright")

    def test_submission_names_override_the_site_job_name(self):
        env = {**self.slurm_environment(), "SBATCH_JOB_NAME": "frontend-name", "SBATCH_PARTITION": "science"}
        self.cli("-b", "slurm", "run", env=env)
        self.finish()
        jobs = self.submissions()
        status = self.cli_result("-b", "slurm", "status", "sample", "--json", "--details", env=env)
        task = json.loads(status.stdout)["tasks"][0]
        self.assertCountEqual([job["name"] for job in task["jobs"]],
                              ["sample__" + name for name in ("gwflow_prepare", "left", "right", "join", "gwflow_complete")])
        self.assertEqual({job["id"]: job["name"] for job in jobs},
                         {job["backend_id"]: job["submission_name"] for job in task["jobs"]})
        self.assertEqual({job["partition"] for job in jobs}, {"science"})
        completion = next(job for job in jobs if "__gwflow_complete__" in job["name"])
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {completion["id"]: {"state": "COMPLETING"}}}))
        workspace = self.work / "work/sample" / task["attempt_id"]
        result = self.work / "results/sample/result.txt"
        for command, succeeds in ((("clean", "--delete"), True), (("run", "--force"), False)):
            report = self.cli("-b", "slurm", *command, "sample", env=env, success=succeeds)
            self.assertIn(completion["name"], report)
            self.assertTrue(workspace.is_dir())
            self.assertEqual(result.read_bytes(), b"leftright")
            self.assertEqual(self.submissions(), jobs)

    def test_local_frontend_preserves_checked_work_until_slurm_completion_stops(self):
        env = self.slurm_environment()
        jobs, completion = self.run_completed_slurm_task(env)
        attempt = self.sample_attempt(env)
        workspace = self.work / "work/sample" / attempt
        staging = list((self.work / ".gwf/gwflow/staging" / attempt).iterdir())
        self.assertTrue(staging)
        result = self.work / "results/sample/result.txt"
        with Client.connect(get_socket_path(self.work)) as client:
            original_jobs = client.status()
        self.overrides(completion, completion["name"], "COMPLETING")
        for flags in ((), ("--delete",)):
            report = self.cli("-b", "local", "clean", "sample", *flags, env=env)
            self.assertIn(completion["name"], report)
            self.assertTrue(workspace.is_dir())
            self.assertTrue(all(path.is_dir() for path in staging))
        for flags in (("--dry-run",), ()):
            report = self.cli("-b", "local", "run", "--force", "sample", *flags, env=env, success=False)
            self.assertIn(completion["name"], report)
            self.assertNoSubmissions(report)
            self.assertEqual(result.read_bytes(), b"leftright")
        self.assertEqual(self.sample_attempt(env), attempt)
        self.assertEqual(self.submissions(), jobs)
        with Client.connect(get_socket_path(self.work)) as client:
            self.assertEqual(client.status(), original_jobs)

        overrides = self.work / "slurm-observations.json"
        overrides.write_text(json.dumps({"squeue": {
            completion["id"]: {"state": "COMPLETING", "reported_state": ""}}}))
        report = self.cli("-b", "local", "clean", "sample", "--delete", env=env, success=False)
        self.assertIn("unresolved submission: " + completion["name"], report)
        self.assertTrue(workspace.is_dir())
        self.overrides(completion, completion["name"], "COMPLETING")
        overrides.rename(self.work / "slurm-observations-after-squeue.json")
        report = self.cli("-b", "local", "clean", "sample", "--delete", env=env)
        self.assertIn(completion["name"], report)
        self.assertTrue(workspace.is_dir())
        self.assertTrue(all(path.is_dir() for path in staging))
        overrides.rename(self.work / "slurm-observations-after-squeue.json")
        report = self.cli("-b", "local", "run", "--force", "sample", env=env, success=False)
        self.assertIn(completion["name"], report)
        self.assertEqual(result.read_bytes(), b"leftright")
        self.assertEqual(self.sample_attempt(env), attempt)
        with Client.connect(get_socket_path(self.work)) as client:
            self.assertEqual(client.status(), original_jobs)
        overrides.unlink()
        self.assertIn("1 removed", self.cli("-b", "local", "clean", "sample", "--delete", env=env))
        self.assertFalse(workspace.exists())
        self.assertFalse(any(path.exists() for path in staging))
        self.assertEqual(result.read_bytes(), b"leftright")

    def test_local_frontend_preserves_work_when_slurm_queue_is_unavailable(self):
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=env)
        self.finish()
        attempt = self.sample_attempt(env)
        (self.work / "squeue-error").touch()
        for command, succeeds in ((("clean",), True), (("clean", "--delete"), False),
                                  (("run", "--force", "--dry-run"), False), (("run", "--force"), False)):
            report = self.cli("-b", "local", *command, "sample", env=env, success=succeeds)
            self.assertIn("admitting Slurm backend", report)
            self.assertIn("Controlled scheduler query failure", report)
            self.assertIn("retry", report)
            self.assertNoSubmissions(report)
        self.assertTrue((self.work / "work/sample" / attempt).is_dir())
        self.assertEqual((self.work / "results/sample/result.txt").read_bytes(), b"leftright")

    def test_foreign_job_does_not_override_checked_completion(self):
        self.environment = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=self.environment)
        self.finish()
        result = self.work / "results/sample/result.txt"
        before = result.read_bytes()
        job = self.submissions()[-1]
        for state in ("RUNNING", "PENDING", "COMPLETED", "FAILED", "CANCELLED"):
            with self.subTest(state=state):
                self.overrides(job, "unrelated-job", state)
                self.assertIn("Reuse", self.cli("-b", "slurm", "run", "--dry-run", env=self.environment))
                self.cli("-b", "slurm", "wait", "sample", "--timeout", "10", env=self.environment)
                self.cli("-b", "slurm", "cancel", "sample", env=self.environment)
                self.assertFalse(self.requests())
                self.assertEqual(result.read_bytes(), before)

        self.overrides(job, "unrelated-job", "RUNNING")
        self.assertIn("1 eligible", self.cli("-b", "slurm", "clean", "sample", env=self.environment))

    def test_contradictory_truncated_and_missing_names_refuse_cancellation(self):
        job = self.held_submission()
        for name in (job["name"][:-1], "sample__right", ""):
            with self.subTest(name=name):
                # A matching live record must not override contradictory accounting identity.
                (self.work / "slurm-observations.json").write_text(json.dumps({
                    "sacct": {job["id"]: {"name": name}}}))
                self.cli("-b", "slurm", "cancel", "sample", "--dry-run", env=self.environment, success=False)
                self.assertFalse(self.requests())

    def test_missing_history_and_query_failure_remain_unresolved(self):
        self.held_submission()
        for marker in ("forgotten-slurm-history", "slurm-query-error"):
            with self.subTest(marker=marker):
                path = self.work / marker
                path.touch()
                output = self.cli("-b", "slurm", "cancel", "sample", env=self.environment, success=False)
                self.assertIn("Slurm Submission identity", output)
                self.assertFalse(self.requests())
                path.unlink()

    def test_unsupported_cancellation_client_refuses_without_requests(self):
        self.held_submission()
        output = self.cli("-b", "slurm", "cancel", "sample", success=False,
                          env={**self.environment, "GWFLOW_TEST_SCANCEL_VERSION": "slurm 23.11.10"})
        self.assertIn("requires scancel 24.11 or newer", output)
        self.assertFalse(self.requests())

    def test_saved_acknowledgements_without_tracking_are_batched(self):
        self.held_submission()
        (self.work / ".gwf/slurm-backend-tracked.json").write_text("{}")
        self.environment["GWFLOW_TEST_RECORD_SLURM_QUERIES"] = "1"
        self.cli("-b", "slurm", "cancel", "sample", "--details", env=self.environment)
        self.assertEqual(len(self.requests()), 3)
        queries = list(map(json.loads, (self.work / "slurm-queries.jsonl").read_text().splitlines()))
        self.assertLessEqual(len(queries), 2, queries)

    def test_full_long_names_and_selected_removed_tasks_keep_scope(self):
        alias = "long_task_" + "x" * 100
        job = self.held_submission(alias=alias, extra_task=True)
        unrelated = self.work / "results/other/out"
        self.wait_for(unrelated.exists)
        unrelated_before = (unrelated.read_bytes(), unrelated.stat().st_mtime_ns)
        self.assertGreater(len(job["name"]), 128)
        preview = self.cli("-b", "slurm", "cancel", alias, "--dry-run", "--details", env=self.environment)
        self.assertIn(job["name"], preview)
        self.assertFalse(self.requests())
        self.cli("-b", "slurm", "cancel", alias, env=self.environment)
        self.assertTrue(self.requests())
        self.assertTrue(all(item["name"].startswith(alias + "__") for item in self.requests()))
        for request in self.requests():
            self.assertIn("--name=" + request["name"], request["args"])
        (self.work / "slurm-cancelled.jsonl").unlink()
        # Removing declarations does not remove recorded current attempts.
        (self.work / "workflow.py").write_text("from gwflow import Workflow\ngwf = Workflow()\n")
        self.cli("-b", "slurm", "cancel", "*", env=self.environment)
        self.assertIn(job["name"], [item["name"] for item in self.requests()])
        self.assertTrue(all(item["name"] in {item["name"] for item in self.submissions()}
                            for item in self.requests()))
        self.assertEqual((unrelated.read_bytes(), unrelated.stat().st_mtime_ns), unrelated_before)

    def test_earlier_admission_of_current_attempt_is_still_identified(self):
        failing = self.work / "fail-right"
        failing.touch()
        self.configure_workflow(right_command=(
            f"if test -e {shlex.quote(str(failing))}; then exit 7; fi; printf right > same.txt"))
        self.environment = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=self.environment)
        test_graphs.TaskGraphTests.settle(self)
        old = next(item for item in self.submissions() if item["name"].startswith("sample__right__"))
        failing.unlink()
        self.cli("-b", "slurm", "run", env=self.environment)
        test_graphs.TaskGraphTests.settle(self)
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")
        self.overrides(old, old["name"])
        recovery = self.cli("-b", "slurm", "recover", "sample", env=self.environment, success=False)
        self.assertIn(old["name"], recovery)
        self.assertFalse(list(self.work.rglob("recovery.json")))
        self.cli("-b", "slurm", "cancel", "sample", env=self.environment)
        self.assertEqual([item["name"] for item in self.requests()], [old["name"]])
        (self.work / "slurm-cancelled.jsonl").unlink()
        self.overrides(old, "unrelated-replacement")
        self.cli("-b", "slurm", "cancel", "*", env=self.environment, success=False)
        self.assertFalse(self.requests())

    def test_checked_retry_remains_reusable_after_failed_computations_history_expires(self):
        env, failed = self.fail_slurm_computation(lose_ack=False)
        self.cli("-b", "slurm", "run", "sample", env=env)
        test_graphs.TaskGraphTests.settle(self)
        self.assertEqual((self.work / "results/sample/result.txt").read_bytes(), b"leftright")
        (self.work / "forgotten-slurm-history").touch()
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                task, = json.loads(self.cli_result("-b", backend, "status", "sample", "--json", env=env).stdout)["tasks"]
                self.assertEqual(task["next_action"], "reuse", task["reason"])
                self.assertNotIn(failed["name"], task["reason"]["message"])

    def test_wait_observes_recovered_slurm_submission_after_a_successful_retry(self):
        env, failed = self.fail_slurm_computation(lose_ack=False)
        history = self.work / "slurm-observations.json"
        history.write_text(json.dumps({"sacct": {failed["id"]: {"missing": True}}}))
        attempt = self.sample_attempt(env)
        self.assertIn("Resolved submission " + failed["name"], self.cli("-b", "local", "recover", "sample", env=env))
        self.cli("-b", "local", "run", "sample", env=env)
        test_graphs.TaskGraphTests.settle(self)
        self.assertEqual((self.work / "results/sample/result.txt").read_bytes(), b"leftright")
        # A Task outside the selection is unstarted and would require another command.
        self.declare_unstarted_task()
        records, submissions = self.snapshot(), self.submissions()
        with Client.connect(get_socket_path(self.work)) as client:
            worker_jobs = client.status()
        for backend in ("local", "slurm"):
            with self.subTest(backend=backend):
                self.overrides(failed, failed["name"], "RUNNING")
                status, = json.loads(self.cli_result("-b", backend, "status", "sample", "--json", env=env).stdout)["tasks"]
                self.assertEqual((status["attempt_id"], status["next_action"]), (attempt, "blocked"))
                self.assertIn(failed["name"], status["reason"]["message"])
                args = ("-b", backend, "wait", "sample", "--interval", "0.2", "--timeout", "8")
                waiting = self.cli_result(*args, env=env, success=False)
                self.assertEqual(waiting.returncode, 124, waiting.stderr)
                self.assertEqual(waiting.stdout, "")
                self.assertIn(failed["name"], waiting.stderr)
                self.assertNotIn("other:", waiting.stderr)
                history.unlink()
                unavailable = self.cli_result(*args, env={**env, "GWFLOW_TEST_SACCT_ERROR_JOB": failed["id"]}, success=False)
                self.assertEqual(unavailable.returncode, 124, unavailable.stderr)
                self.assertIn("Scheduler unavailable", unavailable.stderr)
                self.assertEqual(unavailable.stdout, "")
                status, = json.loads(self.cli_result("-b", backend, "status", "sample", "--json", env=env).stdout)["tasks"]
                self.assertEqual((status["attempt_id"], status["next_action"]), (attempt, "reuse"))
                complete = self.cli_result(*args, env=env)
                self.assertIn("All awaited Task attempts are complete", complete.stderr)
                self.assertEqual(complete.stdout, "")
                self.assertEqual(self.snapshot(), records)
                self.assertEqual(self.submissions(), submissions)
                with Client.connect(get_socket_path(self.work)) as client:
                    self.assertEqual(client.status(), worker_jobs)

    def test_incomplete_scheduler_row_does_not_hide_identifiable_siblings(self):
        job = self.held_submission()
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {job["id"]: {"reported_state": "   "}}}))
        output = self.cli("-b", "slurm", "cancel", "sample", "--details", env=self.environment, success=False)
        self.assertIn("Slurm Submission identity", output)
        self.assertNotIn(job["id"], [item["id"] for item in self.requests()])
        self.assertEqual(len(self.requests()), 2)

    def test_finishing_job_is_active_and_unrelated_arrays_do_not_block_it(self):
        job = self.held_submission()
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {job["id"]: {"state": "COMPLETING", "extra_rows": ["900_[1-20]|PD|other-array"]}}}))
        output = self.cli("-b", "slurm", "cancel", "sample", "--dry-run", env=self.environment)
        self.assertIn("Would request cancellation", output)
        self.assertIn("active work", self.cli("-b", "slurm", "run", "--force", env=self.environment, success=False))
        self.assertFalse(self.requests())

    def test_unparseable_live_identity_cannot_leave_terminal_accounting_authoritative(self):
        job = self.held_submission()
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {job["id"]: {"reported_id": "unreadable-id"}},
            "sacct": {job["id"]: {"state": "COMPLETED"}}}))
        output = self.cli("-b", "slurm", "cancel", "sample", "--dry-run", env=self.environment, success=False)
        self.assertIn("Slurm Submission identity", output)
        self.assertFalse(self.requests())

    def test_truncated_unrelated_array_ids_do_not_break_status(self):
        job = self.held_submission()
        for array_id in ("900_[185,188-191,194-195,19", "900_[25,33,42-43,45-46,48,5",
                         "900_[334-335,338-339,342-34"):
            with self.subTest(array_id=array_id):
                (self.work / "slurm-observations.json").write_text(json.dumps({
                    "squeue": {job["id"]: {"extra_rows": [f"{array_id}|PD|other-array"]}}}))
                result = self.cli_result("-b", "slurm", "status", "sample", "--json", env=self.environment)
                status = json.loads(result.stdout)
                self.assertEqual(status["tasks"][0]["state"], "running")
                output = self.cli("-b", "slurm", "cancel", "sample", "--dry-run", env=self.environment)
                self.assertIn("Would request cancellation", output)
                self.assertFalse(self.requests())

    def test_recovered_earlier_admissions_without_tracking_share_accounting_batch(self):
        failing = self.work / "fail-right"
        failing.touch()
        self.configure_workflow(right_command=(
            f"if test -e {shlex.quote(str(failing))}; then exit 7; fi; printf right > same.txt"))
        self.environment = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=self.environment)
        test_graphs.TaskGraphTests.settle(self)
        # Computation stopped independently; lost accounting requires the
        # ordinary operator assertion before retrying these admissions.
        forgotten = self.work / "forgotten-slurm-history"
        forgotten.touch()
        self.cli("-b", "slurm", "recover", "sample", env=self.environment)
        forgotten.unlink()
        failing.unlink()
        self.cli("-b", "slurm", "run", env=self.environment)
        test_graphs.TaskGraphTests.settle(self)
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")
        (self.work / ".gwf/slurm-backend-tracked.json").write_text("{}")
        self.environment["GWFLOW_TEST_RECORD_SLURM_QUERIES"] = "1"
        self.assertIn("Reuse", self.cli("-b", "slurm", "run", "--dry-run", env=self.environment))
        queries = list(map(json.loads, (self.work / "slurm-queries.jsonl").read_text().splitlines()))
        self.assertLessEqual(len(queries), 3, queries)
