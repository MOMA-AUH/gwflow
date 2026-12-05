"""Cross-backend Completion through installed commands and real local workers."""

import json
import shlex
import subprocess
import sys

from gwf.backends.local import Client, get_socket_path

from record_fixtures import record_path, remove_record
from support import FIXTURES, LocalBackendTestCase
import test_fresh
import test_managed_recovery
import test_slurm_identity


class SlurmCompletionTests(LocalBackendTestCase):
    configure_workflow = test_fresh.FreshAttemptTests.configure_workflow
    slurm_environment = test_managed_recovery.ManagedCoordinationTests.slurm_environment
    overrides = test_slurm_identity.SlurmIdentityTests.overrides
    submissions = test_slurm_identity.SlurmIdentityTests.submissions
    requests = test_slurm_identity.SlurmIdentityTests.requests

    def completed_producer(self):
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", "a", env=env)
        self.finish()
        completion, = (job for job in self.submissions() if job["name"].startswith("a__gwflow_complete__"))
        return env, completion

    def status(self, backend, name, env):
        result = self.cli_result("-b", backend, "status", name, "--json", "--details", env=env)
        task, = json.loads(result.stdout)["tasks"]
        return task

    def assert_producer_computation_preserved(self, before, after):
        self.assertEqual(after["attempt_id"], before["attempt_id"])
        self.assertEqual(after["next_action"], "reuse")
        self.assertEqual([job["submission_name"] for job in after["jobs"][:-1]],
                         [job["submission_name"] for job in before["jobs"][:-1]])

    def test_exact_canceled_completion_overrides_compacted_results_on_either_backend(self):
        env, completion = self.completed_producer()
        attempt = self.status("slurm", "a", env)["attempt_id"]
        self.overrides(completion, completion["name"], "CANCELLED")
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                task = self.status(backend, "a", env)
                self.assertEqual(task["state"], "canceled")
                self.assertEqual(task["progress"], {"completed": 2, "total": 3})
                self.assertEqual(task["next_action"], "finish")
                self.assertEqual(task["attempt_id"], attempt)
                job, = (item for item in task["jobs"] if item["name"] == "a__gwflow_complete")
                self.assertEqual((job["submission_name"], job["state"]), (completion["name"], "canceled"))
                preview = self.cli("-b", backend, "run", "a", "--dry-run", env=env)
                self.assertIn("retry completion only", preview)
                self.assertIn("1 job across 1 Task", preview)

    def test_wait_observes_admitting_slurm_after_compaction(self):
        env, completion = self.completed_producer()
        for state, exit_code, diagnostic in (("CANCELLED", 1, "Jobs failed or canceled"),
                                             ("COMPLETING", 124, "Waiting timed out")):
            self.overrides(completion, completion["name"], state)
            for backend in ("slurm", "local"):
                with self.subTest(state=state, backend=backend):
                    result = self.cli_result("-b", backend, "wait", "a", "--timeout", "8", env=env, success=False)
                    self.assertEqual(result.returncode, exit_code, result.stderr)
                    self.assertIn(diagnostic, result.stderr)
                    self.assertEqual(result.stdout, "")

    def recorded_cancellation(self):
        env, completion = self.completed_producer()
        self.assert_consumer_refused_after_accounting_changes("slurm", env, completion, "CANCELLED")
        return env, completion

    def test_cancellation_receipt_keeps_recorded_outcome_after_accounting_expires(self):
        env, completion = self.recorded_cancellation()
        for backend in ("slurm", "local"):
            self.overrides(completion, completion["name"], "CANCELLED")
            terminal = self.cli("-b", backend, "cancel", "a", "c", "--dry-run", "--details", env=env)
            self.assertIn("a__gwflow_complete: Confirmed inactive (cancelled)", terminal)
            self.assertIn("c__compute: Not admitted\n    Submission: not submitted", terminal)
            self.assertEqual(self.requests(), [])
            (self.work / "slurm-observations.json").write_text(json.dumps({
                "sacct": {completion["id"]: {"missing": True}}}))
            for flags in (["--dry-run"], ["--details"]):
                with self.subTest(backend=backend, flags=flags):
                    recorded = self.cli("-b", backend, "cancel", "a", "c", *flags, env=env)
                    self.assertIn("a__gwflow_complete: Recorded cancellation. Current inactivity is unverified.", recorded)
                    self.assertIn("Submission: " + completion["name"], recorded)
                    self.assertIn("Backend job: " + completion["id"], recorded)
                    self.assertEqual(self.requests(), [])

    def test_mixed_cancellation_keeps_recorded_outcome_and_addresses_only_verified_work(self):
        env, completion = self.recorded_cancellation()
        prepare, compute, _ = self.submissions()
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {completion["id"]: {"name": "another-job", "state": "RUNNING"},
                       prepare["id"]: {"state": "RUNNING"}, compute["id"]: {"state": "RUNNING"}},
            "sacct": {completion["id"]: {"missing": True}, prepare["id"]: {"name": "another-preparation"}}}))
        for backend in ("local", "slurm"):
            for flags in (["--dry-run"], []):
                with self.subTest(backend=backend, flags=flags):
                    result = self.cli_result("-b", backend, "cancel", "a", "c", "--details", *flags,
                                             env=env, success=False)
                    self.assertEqual(result.returncode, 1)
                    errors = 2 if backend == "local" else 1
                    self.assertIn(f"Cancellation incomplete: {errors} job", result.stderr)
                    self.assertIn("a__gwflow_complete: Recorded cancellation. Current inactivity is unverified.", result.stdout)
                    self.assertIn("Submission: " + completion["name"], result.stdout)
                    self.assertIn("Backend job: " + completion["id"], result.stdout)
                    self.assertIn("a__gwflow_prepare: Unresolved job identity", result.stdout)
                    self.assertIn("Submission: " + prepare["name"], result.stdout)
                    if backend == "local":
                        self.assertIn("Active on the admitting Slurm backend", result.stdout)
                    else:
                        self.assertIn("Would request cancellation" if flags else "1 cancellation request accepted", result.stdout)
                    expected = [compute["name"]] if backend == "slurm" and not flags else []
                    self.assertEqual([request["name"] for request in self.requests()], expected)

    def test_earlier_cancellation_keeps_its_receipt_and_incomplete_identity_after_retry(self):
        env, completion = self.recorded_cancellation()
        attempt = self.status("slurm", "a", env)["attempt_id"]
        self.cli("-b", "slurm", "run", "a", env=env)
        self.finish()
        self.assertEqual(self.status("slurm", "a", env)["attempt_id"], attempt)
        self.assertNotEqual(self.submissions()[-1]["name"], completion["name"])
        (self.work / "slurm-observations.json").write_text(json.dumps({"sacct": {completion["id"]: {"missing": True}}}))
        for backend in ("slurm", "local"):
            for flags in (["--dry-run"], ["--details"]):
                with self.subTest(backend=backend, flags=flags):
                    result = self.cli_result("-b", backend, "cancel", "a", *flags, env=env, success=False)
                    self.assertIn("Cancellation incomplete: 1 job", result.stderr)
                    self.assertIn("Recorded cancellation. Current inactivity is unverified.", result.stdout)
                    self.assertIn("Unresolved job identity", result.stdout)
                    self.assertIn("Submission: " + completion["name"], result.stdout)
                    self.assertIn("Backend job: " + completion["id"], result.stdout)
                    self.assertEqual(self.requests(), [])

    def test_cancellation_receipt_retains_its_job_id_when_ack_and_tracking_are_unavailable(self):
        env, completion = self.recorded_cancellation()
        admission = completion["name"].rsplit("__", 1)[-1]
        remove_record(record_path(self.work, "a", f"admissions/{admission}/ack.json"))
        (self.work / ".gwf/slurm-backend-tracked.json").write_text("{}")
        (self.work / "slurm-observations.json").write_text(json.dumps({"sacct": {completion["id"]: {"missing": True}}}))
        for backend in ("slurm", "local"):
            for flags in (["--dry-run"], ["--details"]):
                with self.subTest(backend=backend, flags=flags):
                    result = self.cli("-b", backend, "cancel", "a", *flags, env=env)
                    self.assertIn("Recorded cancellation. Current inactivity is unverified.", result)
                    self.assertIn("Submission: " + completion["name"], result)
                    self.assertIn("Backend job: " + completion["id"], result)
                    self.assertEqual(self.requests(), [])
        self.overrides(completion, completion["name"], "RUNNING")
        for backend in ("slurm", "local"):
            result = self.cli_result("-b", backend, "cancel", "a", "--details", env=env, success=False)
            self.assertIn("Unresolved job identity", result.stdout)
            self.assertIn("Recorded cancellation. Current inactivity is unverified.", result.stdout)
            self.assertIn("Backend job: " + completion["id"] + " (at recorded cancellation)", result.stdout)
            self.assertEqual(self.requests(), [])

    def test_only_slurm_can_cancel_a_still_active_compacted_completion(self):
        env, completion = self.completed_producer()
        self.overrides(completion, completion["name"], "COMPLETING")
        retained = self.work / "results/a/result.txt"
        self.assertEqual(retained.read_bytes(), b"a")
        for options in (["--dry-run"], []):
            with self.subTest(local=options):
                result = self.cli_result("-b", "local", "cancel", "a", *options, env=env, success=False)
                self.assertIn(completion["name"], result.stdout)
                self.assertIn("active", result.stdout)
                self.assertIn("-b slurm", result.stdout)
                self.assertEqual(self.requests(), [])

        preview = self.cli("-b", "slurm", "cancel", "a", "--dry-run", env=env)
        self.assertIn("Would send 1 cancellation request", preview)
        self.assertIn(completion["name"], preview)
        self.assertEqual(self.requests(), [])
        receipt = self.cli("-b", "slurm", "cancel", "a", env=env)
        self.assertIn("1 cancellation request accepted; jobs may still be stopping", receipt)
        self.assertIn(completion["name"], receipt)
        request, = self.requests()
        self.assertEqual(request["id"], completion["id"])
        self.assertIn("--ctld", request["args"])
        self.assertIn("--name=" + completion["name"], request["args"])
        self.assertEqual(retained.read_bytes(), b"a")

    def test_local_cancel_continues_to_address_local_jobs_in_a_mixed_selection(self):
        held, release = (self.work / name for name in ("b-held", "b-release"))
        gate = f"touch {shlex.quote(str(held))}; while [ ! -e {shlex.quote(str(release))} ]; do sleep .05; done; "
        self.configure_workflow(producer_prefixes={"b": gate})
        self.addCleanup(release.touch)
        env, foreign = self.completed_producer()
        self.overrides(foreign, foreign["name"], "COMPLETING")
        self.cli("-b", "local", "run", "b", env=env)
        self.wait_for(held.exists)
        compute = self.status("local", "b", env)["jobs"][1]["submission_name"]
        result = self.cli_result("-b", "local", "cancel", "a", "b", env=env, success=False)
        self.assertIn(foreign["name"], result.stdout)
        self.assertIn("-b slurm", result.stdout)
        self.assertIn(compute, result.stdout)
        self.assertIn("Cancellation requested", result.stdout)
        self.wait_for(lambda: self.status("local", "b", env)["jobs"][1]["state"] == "canceled")
        self.assertEqual(self.requests(), [])
        self.assertEqual((self.work / "results/a/result.txt").read_bytes(), b"a")

    def test_local_cancel_reports_an_earlier_slurm_completion_only_while_active(self):
        env, earlier = self.completed_producer()
        self.overrides(earlier, earlier["name"], "CANCELLED")
        self.cli("-b", "slurm", "run", "a", env=env)
        self.finish()
        inactive = self.cli("-b", "local", "cancel", "a", env=env)
        self.assertIn("No admitted work to cancel", inactive)
        self.overrides(earlier, earlier["name"], "COMPLETING")
        result = self.cli_result("-b", "local", "cancel", "a", env=env, success=False)
        self.assertIn(earlier["name"], result.stdout)
        self.assertIn("-b slurm", result.stdout)
        self.assertEqual(self.requests(), [])

    def test_ordinary_completion_retry_keeps_work_while_earlier_submission_is_active(self):
        env, earlier = self.completed_producer()
        attempt = self.status("slurm", "a", env)["attempt_id"]
        self.overrides(earlier, earlier["name"], "CANCELLED")
        self.cli("-b", "slurm", "run", "a", env=env)
        self.finish()
        admitted = self.submissions()
        with Client.connect(get_socket_path(self.work)) as client:
            worker_jobs = set(client.status())
        self.assertNotEqual(admitted[-1]["name"], earlier["name"])
        retained = self.work / "results/a/result.txt"
        source, = (self.work / "work/a" / attempt).rglob("private.txt")
        for backend in ("slurm", "local"):
            for state in ("PENDING", "RUNNING", "COMPLETING"):
                with self.subTest(backend=backend, state=state):
                    self.overrides(earlier, earlier["name"], state)
                    task = self.status(backend, "a", env)
                    self.assertEqual(task["next_action"], "blocked")
                    self.assertEqual(task["attempt_id"], attempt)
                    self.assertIn(earlier["name"], task["reason"]["message"])
                    preview = self.cli("-b", backend, "run", "a", "--dry-run", env=env, success=False)
                    self.assertIn(earlier["name"], preview)
                    kept = self.cli("-b", backend, "clean", "a", "--delete", env=env)
                    self.assertIn(earlier["name"], kept)
                    refused = self.cli("-b", backend, "clean", "--attempt", attempt, "--delete", env=env, success=False)
                    self.assertIn(earlier["name"], refused)
                    refused = self.cli("-b", backend, "run", "a", "--force", env=env, success=False)
                    self.assertIn(earlier["name"], refused)
                    self.assertNoSubmissions(refused)
                    self.assertEqual(self.submissions(), admitted)
                    self.assertEqual((retained.read_bytes(), source.read_bytes()), (b"a", b"a"))
        with Client.connect(get_socket_path(self.work)) as client:
            self.assertEqual(set(client.status()), worker_jobs)
        for backend in ("slurm", "local"):
            wait = self.cli_result("-b", backend, "wait", "a", "--timeout", "8", env=env, success=False)
            self.assertEqual(wait.returncode, 124, wait.stderr)
            self.assertIn(earlier["name"], wait.stderr)
        forgotten = self.work / "forgotten-slurm-history"
        for history in ("expired", "recycled"):
            if history == "expired":
                forgotten.touch()
            else:
                forgotten.unlink()
                self.overrides(earlier, "unrelated-job", "RUNNING")
            for backend in ("slurm", "local"):
                with self.subTest(backend=backend, history=history):
                    self.assertEqual(self.status(backend, "a", env)["next_action"], "reuse")
                    preview = self.cli("-b", backend, "clean", "--attempt", attempt, env=env)
                    self.assertIn("1 eligible", preview)
        self.overrides(earlier, earlier["name"], "COMPLETED")
        self.assertIn("1 removed", self.cli("-b", "local", "clean", "a", "--delete", env=env))
        self.assertFalse(source.exists())
        self.assertEqual(retained.read_bytes(), b"a")
        run = self.cli("-b", "slurm", "run", "a", "--force", env=env)
        self.assertIn("Submitted 3 jobs across 1 Task", run)
        self.finish()
        self.assertNotEqual(self.status("slurm", "a", env)["attempt_id"], attempt)

    def check_retried_producer_across_commands(self, *, assisted):
        env = self.slurm_environment()
        self.stop_worker(self.worker)
        self.worker = self.start_worker(env=env)
        if assisted:
            permit = shlex.quote(str(self.work / "permit-retry"))
            self.configure_workflow(producer_prefixes={"a": f"if ! test -f {permit}; then touch {permit}; exit 7; fi; "})
        self.cli("-b", "slurm", "run", "a", env=env)
        self.settle()
        local = "compute" if assisted else "gwflow_complete"
        earlier = next(job for job in self.submissions() if job["name"].startswith(f"a__{local}__"))
        attempt = self.status("slurm", "a", env)["attempt_id"]
        if assisted:
            (self.work / "slurm-observations.json").write_text(json.dumps({"sacct": {earlier["id"]: {"missing": True}}}))
            recovery = self.cli("-b", "local", "recover", "a", env=env)
            self.assertIn("Resolved submission " + earlier["name"], recovery)
        else:
            self.overrides(earlier, earlier["name"], "CANCELLED")
        count = "2 jobs" if assisted else "1 job"
        self.assertIn(f"Submitted {count} across 1 Task", self.cli("-b", "slurm", "run", "a", env=env))
        self.settle()
        current = self.status("slurm", "a", env)
        latest = next(job for job in current["jobs"] if job["name"] == f"a__{local}")
        self.assertNotEqual(latest["submission_name"], earlier["name"])
        self.assertEqual(current["attempt_id"], attempt)
        result = self.work / "results/a/result.txt"
        self.assertEqual(result.read_bytes(), b"a")
        result.write_bytes(b"damaged retained file")
        source, = (self.work / "work/a" / attempt).rglob("committed/private.txt")
        snapshot = [(path.stat().st_ino, path.read_bytes()) for path in (result, source)]
        admitted = self.submissions()
        self.overrides(earlier, earlier["name"], "RUNNING")
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                task = self.status(backend, "a", env)
                self.assertEqual((task["attempt_id"], task["next_action"]), (attempt, "blocked"))
                self.assertIn(earlier["name"], task["reason"]["message"])
                for args in (("run", "a"), ("run", "a", "--force"), ("run", "c"), ("recover", "a"),
                             ("clean", "--attempt", attempt, "--delete")):
                    refusal = self.cli_result("-b", backend, *args, env=env, success=False)
                    self.assertEqual(refusal.returncode, 1)
                    self.assertIn(earlier["name"], refusal.stdout + refusal.stderr)
                    self.assertNoSubmissions(refusal.stdout + refusal.stderr)
                kept = self.cli("-b", backend, "clean", "a", "--delete", env=env)
                self.assertIn("Kept — active work: " + earlier["name"], kept)
                wait = self.cli_result("-b", backend, "wait", "a", "--timeout", "8", env=env, success=False)
                self.assertEqual(wait.returncode, 124, wait.stderr)
                self.assertIn(earlier["name"], wait.stderr)
                preview = self.cli_result("-b", backend, "cancel", "a", "--dry-run", "--details", env=env,
                                          success=backend == "slurm")
                self.assertEqual(preview.returncode, 0 if backend == "slurm" else 1)
                self.assertIn(earlier["name"], preview.stdout)
                self.assertIn("Backend job: " + earlier["id"], preview.stdout)
                self.assertEqual(self.requests(), [])
                self.assertEqual(self.submissions(), admitted)
                self.assertEqual([(path.stat().st_ino, path.read_bytes()) for path in (result, source)], snapshot)

        self.assertIn("Submitted 3 jobs across 1 Task", self.cli("-b", "slurm", "run", "b", env=env))
        self.settle()
        self.assertEqual((self.work / "results/b/result.txt").read_bytes(), b"b")
        self.assertEqual([job["name"].split("__")[0] for job in self.submissions()[len(admitted):]], ["b"] * 3)
        self.overrides(earlier, earlier["name"], "COMPLETED")
        repair = self.cli("-b", "slurm", "run", "a", "--details", env=env)
        self.assertIn("a__gwflow_complete: confirmed submitted", repair)
        self.assertEqual(repair.count(": confirmed submitted"), 1)
        self.settle()
        self.assertEqual((result.read_bytes(), source.read_bytes()), (b"a", b"a"))
        self.assertIn("Submitted 3 jobs across 1 Task", self.cli("-b", "slurm", "run", "c", env=env))
        self.settle()
        self.assertEqual((self.work / "results/c/result.txt").read_bytes(), b"a")
        (self.work / "forgotten-slurm-history").touch()
        finished = self.submissions()
        for backend in ("slurm", "local"):
            task = self.status(backend, "a", env)
            self.assertEqual((task["attempt_id"], task["next_action"]), (attempt, "reuse"))
            self.cli("-b", backend, "wait", "c", "--timeout", "8", env=env)
        self.assertEqual(self.submissions(), finished)

    def test_ordinary_retry_protects_repair_and_consumer_while_independent_work_proceeds(self):
        self.check_retried_producer_across_commands(assisted=False)

    def test_operator_assisted_retry_protects_repair_and_consumer_while_independent_work_proceeds(self):
        self.check_retried_producer_across_commands(assisted=True)

    def check_active_producer_at_consumer_admission(self, *, changed_name):
        release = self.work / "release-producer"
        self.configure_workflow(producer_prefixes={"a": f"while ! test -f {shlex.quote(str(release))}; do sleep .05; done; "})
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", "a", env=env)
        admitted = self.submissions()
        completion, = (job for job in admitted if job["name"].startswith("a__gwflow_complete__"))
        try:
            with subprocess.Popen(
                [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "gate_admission_gwflow_prepare",
                 "c", "-b", "slurm", "run", "c", "--details"], cwd=self.work, env=env,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            ) as process:
                try:
                    self.wait_for((self.work / "frontend-held").exists)
                    self.overrides(completion, "unrelated-job" if changed_name else completion["name"],
                                   "RUNNING" if changed_name else "FAILED")
                finally:
                    (self.work / "frontend-release").touch()
                stdout, stderr = process.communicate(timeout=30)
            self.assertEqual(process.returncode, 1, stdout + stderr)
            self.assertIn(completion["name"], stdout + stderr)
            self.assertNoSubmissions(stdout + stderr)
            self.assertEqual(self.submissions(), admitted)
            self.assertFalse((self.work / "results/c").exists())
            if changed_name:
                (self.work / "slurm-observations.json").unlink()
                self.assertIn("Submitted 3 jobs across 1 Task", self.cli("-b", "slurm", "run", "c", env=env))
                prepare, = (job for job in self.submissions() if job["name"].startswith("c__gwflow_prepare__"))
                self.assertIn("--dependency=afterok:" + completion["id"], prepare["args"])
        finally:
            release.touch()
            self.settle()
        self.assertEqual((self.work / "results/a/result.txt").read_bytes(), b"a")
        if changed_name:
            self.assertEqual((self.work / "results/c/result.txt").read_bytes(), b"a")

    def test_consumer_rechecks_active_producer_before_attaching_recycled_id(self):
        self.check_active_producer_at_consumer_admission(changed_name=True)

    def test_consumer_rechecks_active_producer_before_attaching_failed_dependency(self):
        self.check_active_producer_at_consumer_admission(changed_name=False)

    def test_local_plugin_rechecks_failed_live_dependency_before_consumer_admission(self):
        release = self.work / "release-computation"
        fail = self.work / "fail-computation"
        fail.touch()
        self.configure_workflow(producer_prefixes={"a": f"while ! test -f {shlex.quote(str(release))}; do sleep .05; done; "
                                                       f"if test -f {shlex.quote(str(fail))}; then exit 7; fi; "})
        env = test_managed_recovery.ManagedCoordinationTests.inject(self, record_acceptances=True)
        self.cli("-b", "recovery_fixture", "run", "a", env=env)
        accepted = self.work / "backend-acceptances.jsonl"
        before = accepted.read_bytes()
        completion, = (job for row in before.splitlines() if (job := json.loads(row))["name"].startswith("a__gwflow_complete__"))
        with subprocess.Popen(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "gate_admission_gwflow_prepare",
             "c", "-b", "recovery_fixture", "run", "c", "--details"], cwd=self.work, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ) as process:
            try:
                self.wait_for((self.work / "frontend-held").exists)
                release.touch()
                self.settle()
            finally:
                release.touch()
                (self.work / "frontend-release").touch()
            stdout, stderr = process.communicate(timeout=30)
        self.assertEqual(process.returncode, 1, stdout + stderr)
        self.assertIn(completion["name"], stdout + stderr)
        self.assertNoSubmissions(stdout + stderr)
        self.assertEqual(accepted.read_bytes(), before)
        self.assertFalse((self.work / "results/c").exists())
        fail.unlink()
        self.cli("run", "c")
        self.settle()
        self.assertEqual((self.work / "results/c/result.txt").read_bytes(), b"a")

    def check_reused_producer_at_consumer_admission(self, backend, local):
        env, earlier = self.completed_producer()
        self.overrides(earlier, earlier["name"], "CANCELLED")
        self.assertIn("Submitted 1 job across 1 Task", self.cli("-b", "slurm", "run", "a", env=env))
        self.settle()
        admitted = self.submissions()
        with Client.connect(get_socket_path(self.work)) as client:
            worker_jobs = set(client.status())
        with subprocess.Popen(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "gate_admission_" + local, "c",
             "-b", backend, "run", "c", "--details"], cwd=self.work, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ) as process:
            try:
                self.wait_for((self.work / "frontend-held").exists)
                self.overrides(earlier, earlier["name"], "RUNNING")
            finally:
                (self.work / "frontend-release").touch()
            stdout, stderr = process.communicate(timeout=30)
        self.assertEqual(process.returncode, 1, stdout + stderr)
        self.assertIn(earlier["name"], stdout + stderr)
        accepted = int(local == "compute")
        self.assertEqual(stdout.count(": confirmed submitted"), accepted, stdout + stderr)
        if accepted:
            self.assertIn("c__gwflow_prepare: confirmed submitted", stdout)
        else:
            self.assertNoSubmissions(stdout + stderr)
        extra = self.submissions()[len(admitted):]
        self.assertEqual(len(extra), accepted if backend == "slurm" else 0)
        if extra:
            self.assertTrue(extra[0]["name"].startswith("c__gwflow_prepare__"))
        with Client.connect(get_socket_path(self.work)) as client:
            self.assertEqual(len(set(client.status()) - worker_jobs), accepted)
        self.assertFalse((self.work / "results/c/result.txt").exists())
        self.assertEqual((self.work / "results/a/result.txt").read_bytes(), b"a")
        self.overrides(earlier, earlier["name"], "COMPLETED")
        self.settle()
        self.assertIn(f"Submitted {3 - accepted} jobs across 1 Task", self.cli("-b", backend, "run", "c", env=env))
        self.settle()
        self.assertEqual((self.work / "results/c/result.txt").read_bytes(), b"a")

    def test_consumer_admission_rechecks_earlier_completion_of_reused_producer(self):
        self.check_reused_producer_at_consumer_admission("local", "gwflow_prepare")

    def test_consumer_computation_rechecks_earlier_completion_after_preparation_admission(self):
        self.check_reused_producer_at_consumer_admission("slurm", "compute")

    def test_local_consumer_computation_rechecks_slurm_producer_after_preparation_admission(self):
        self.check_reused_producer_at_consumer_admission("local", "compute")

    def test_local_cancel_keeps_conflicting_slurm_identities_unresolved(self):
        env, completion = self.completed_producer()
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {completion["id"]: {"state": "COMPLETING"}},
            "sacct": {completion["id"]: {"name": "another-submission"}}}))
        result = self.cli_result("-b", "local", "cancel", "a", env=env, success=False)
        self.assertIn("Unresolved job identity", result.stdout)
        self.assertIn(completion["name"], result.stdout)
        self.assertNotIn("Active on the admitting Slurm backend", result.stdout)
        self.assertEqual(self.requests(), [])

    def test_local_cancel_batches_slurm_observations_when_tracking_is_lost(self):
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", "a", "b", env=env)
        self.finish()
        (self.work / ".gwf/slurm-backend-tracked.json").write_text("{}")
        env["GWFLOW_TEST_RECORD_SLURM_QUERIES"] = "1"
        preview = self.cli("-b", "local", "cancel", "a", "b", "--dry-run", env=env)
        self.assertEqual(preview.count("No admitted work to cancel"), 2)
        queries = list(map(json.loads, (self.work / "slurm-queries.jsonl").read_text().splitlines()))
        self.assertEqual(sum(query["command"] == "squeue" for query in queries), 1, queries)
        accounting = [query["args"] for query in queries if query["command"] == "sacct"]
        self.assertLessEqual(len(accounting), 2, queries)
        queried_ids = [job_id for args in accounting for job_id in args[args.index("--jobs") + 1].split(",")]
        self.assertCountEqual(queried_ids, [job["id"] for job in self.submissions()])

    def test_local_consumer_waits_for_the_completion_only_retry(self):
        # Leave one core free for the consumer, while a two-core completion
        # retry waits for the independent Task b to release its core.
        held, release = (self.work / name for name in ("b-held", "b-release"))
        gate = f"touch {shlex.quote(str(held))}; while [ ! -e {shlex.quote(str(release))} ]; do sleep .05; done; "
        options = {"producer_prefixes": {"b": gate}, "completion_defaults": {"cores": 2}}
        self.configure_workflow(consumer=False, **options)
        env, completion = self.completed_producer()
        producer = self.status("slurm", "a", env)
        self.configure_workflow(**options)
        self.overrides(completion, completion["name"], "COMPLETING")
        active = self.status("local", "a", env)
        self.assertEqual(active["jobs"][-1]["observed_state"], "running")
        self.assertEqual(active["progress"], {"completed": 2, "total": 3})
        blocked = self.cli("-b", "local", "run", "c", env=env, success=False)
        self.assertIn(completion["name"], blocked)
        self.assertNoSubmissions(blocked)
        self.assertFalse((self.work / "work/c").exists())

        self.overrides(completion, completion["name"], "CANCELLED")
        preview = self.cli("-b", "local", "run", "c", "--dry-run", env=env)
        self.assertIn("retry completion only", preview)
        self.assertIn("4 jobs across 2 Tasks", preview)
        self.addCleanup(release.touch)
        self.cli("-b", "local", "run", "b", env=env)
        self.wait_for(held.exists)
        run = self.cli("-b", "local", "run", "c", env=env)
        self.assertIn("Submitted 4 jobs across 2 Tasks", run)
        retry = self.status("local", "a", env)
        self.assertEqual(retry["jobs"][-1]["state"], "queued")
        self.assertNotEqual(retry["jobs"][-1]["submission_name"], completion["name"])
        consumer = self.status("local", "c", env)
        self.assertEqual([job["state"] for job in consumer["jobs"]], ["queued"] * 3)
        self.assertEqual((self.work / "trace").read_text(), "a\n")
        release.touch()
        self.finish()
        self.assertEqual((self.work / "results/c/result.txt").read_bytes(), b"a")
        self.assertCountEqual((self.work / "trace").read_text().splitlines(), ["a", "b", "c"])
        after = self.status("local", "a", env)
        self.assert_producer_computation_preserved(producer, after)

    def test_checked_completion_survives_expired_history_and_recycled_ids(self):
        env, completion = self.completed_producer()
        for history in ("completed", "expired", "recycled"):
            missing = self.work / "forgotten-slurm-history"
            if history == "expired":
                missing.touch()
            elif history == "recycled":
                missing.unlink()
                self.overrides(completion, "unrelated-job", "CANCELLED")
            for backend in ("slurm", "local"):
                with self.subTest(history=history, backend=backend):
                    self.assertEqual(self.status(backend, "a", env)["next_action"], "reuse")
                    self.cli("-b", backend, "wait", "a", "--timeout", "8", env=env)

    def test_slurm_consumer_finishes_after_producer_scheduler_history_expires(self):
        env, _ = self.completed_producer()
        (self.work / "forgotten-slurm-history").touch()
        run = self.cli("-b", "slurm", "run", "c", env=env)
        self.assertRegex(run, r"Task a\s+Reuse\s+")
        self.assertIn("Submitted 3 jobs across 1 Task", run)
        self.finish()
        self.assertEqual((self.work / "trace").read_text().splitlines(), ["a", "c"])
        self.assertEqual((self.work / "results/c/result.txt").read_bytes(), b"a")

    def test_query_error_keeps_waiting_and_blocks_consumer_admission(self):
        env, _ = self.completed_producer()
        (self.work / "squeue-error").touch()
        for backend in ("slurm", "local"):
            with self.subTest(backend=backend):
                result = self.cli_result("-b", backend, "wait", "a", "--timeout", "8", "--interval", "0.1",
                                         env=env, success=False)
                self.assertEqual(result.returncode, 124, result.stderr)
                self.assertIn("Scheduler unavailable", result.stderr)
                self.assertIn("Controlled scheduler query failure", result.stderr)
                blocked = self.cli("-b", backend, "run", "c", env=env, success=False)
                self.assertIn("Controlled scheduler query failure", blocked)
                self.assertNoSubmissions(blocked)
                self.assertFalse((self.work / "work/c").exists())

    def assert_consumer_refused_after_accounting_changes(self, backend, env, completion, state):
        # Planning sees no row for the producer. The next query sees the
        # exact Completion Submission return in accounting.
        job_id = completion["id"]
        (self.work / "slurm-observations.json").write_text(json.dumps({"sacct": {job_id: {"missing": True}}}))
        (self.work / "slurm-observations-after-sacct.json").write_text(json.dumps({
            "sacct": {job_id: {"name": completion["name"], "state": state}}}))
        before = self.submissions()
        trace = (self.work / "trace").read_bytes()
        with Client.connect(get_socket_path(self.work)) as client:
            worker_jobs = set(client.status())
        run = self.cli("-b", backend, "run", "c", env=env, success=False)
        self.assertRegex(run, r"Task a\s+Reuse\s+")
        self.assertIn(completion["name"], run)
        self.assertNoSubmissions(run)
        self.assertEqual(self.submissions(), before)
        with Client.connect(get_socket_path(self.work)) as client:
            self.assertEqual(set(client.status()), worker_jobs)
        self.assertEqual((self.work / "trace").read_bytes(), trace)
        self.assertFalse((self.work / "results/c/result.txt").exists())

    def test_local_admission_rechecks_a_reused_producer_before_submitting_its_consumer(self):
        env, completion = self.completed_producer()
        self.assert_consumer_refused_after_accounting_changes("local", env, completion, "CANCELLED")

    def test_slurm_admission_rechecks_a_reused_producer_before_submitting_its_consumer(self):
        env, completion = self.completed_producer()
        self.assert_consumer_refused_after_accounting_changes("slurm", env, completion, "CANCELLED")
        (self.work / "forgotten-slurm-history").touch()
        recovered = self.cli("-b", "local", "recover", "a", env=env)
        self.assertIn("Resolved submission " + completion["name"], recovered)
        run = self.cli("-b", "local", "run", "a", env=env)
        self.assertIn("Submitted 1 job across 1 Task", run)
        self.finish()
        self.cli("-b", "local", "run", "c", env=env)
        self.finish()
        self.assertEqual((self.work / "trace").read_text().splitlines(), ["a", "c"])
        self.assertEqual((self.work / "results/c/result.txt").read_bytes(), b"a")

    def test_slurm_refusal_identifies_the_completion_whose_acknowledgement_is_being_reconciled(self):
        release = self.work / "release"
        gate = f"while [ ! -e {shlex.quote(str(release))} ]; do sleep .05; done; "
        self.configure_workflow(producer_prefixes={"a": gate})
        env = self.slurm_environment()
        try:
            # Interrupt after admitting computation, then let Slurm accept
            # Completion while its frontend fails to save the acknowledgement.
            for phase in ("after_computation_ack", "ack_write_error"):
                result = subprocess.run(
                    [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), phase, "a",
                     "-b", "slurm", "run", "a"], cwd=self.work, env=env, capture_output=True, text=True, timeout=30)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("injected acknowledgement storage failure", result.stderr)
        finally:
            release.touch()
        self.finish()
        completion, = (job for job in self.submissions() if job["name"].startswith("a__gwflow_complete__"))
        self.assert_consumer_refused_after_accounting_changes("slurm", env, completion, "FAILED")

    def test_slurm_admission_rechecks_when_accounting_changes_while_recording_consumer_intent(self):
        env, completion = self.completed_producer()
        history = self.work / "slurm-observations.json"
        history.write_text(json.dumps({"sacct": {completion["id"]: {"missing": True}}}))
        before = self.submissions()
        with subprocess.Popen(
            [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "gate_submission_selection", "c",
             "-b", "slurm", "run", "c"], cwd=self.work, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ) as process:
            try:
                self.wait_for((self.work / "submission-held").exists)
                history.write_text(json.dumps({"sacct": {completion["id"]: {"state": "FAILED"}}}))
            finally:
                (self.work / "submission-release").touch()
            stdout, stderr = process.communicate(timeout=20)
        self.assertNotEqual(process.returncode, 0, stdout + stderr)
        self.assertIn(completion["name"], stdout + stderr)
        self.assertEqual(self.submissions(), before)
        self.assertEqual((self.work / "trace").read_text(), "a\n")
        self.assertFalse((self.work / "results/c/result.txt").exists())

    def failed_consumer_with_successful_preparation(self, backend):
        permit = self.work / "permit"
        self.configure_workflow(consumer_command=f"test -f {shlex.quote(str(permit))} || exit 7; cat {{source}} > {{out}}")
        env, completion = self.completed_producer()
        self.cli("-b", backend, "run", "c", env=env)
        self.settle()
        failed = self.status(backend, "c", env)
        self.assertEqual([job["state"] for job in failed["jobs"][:2]], ["completed", "failed"])
        permit.touch()
        return env, completion

    def test_slurm_computation_retry_rechecks_its_prepared_consumers_producer(self):
        env, completion = self.failed_consumer_with_successful_preparation("slurm")
        producer = self.status("slurm", "a", env)
        self.assert_consumer_refused_after_accounting_changes("slurm", env, completion, "FAILED")

        before = self.submissions()
        history = self.work / "slurm-observations.json"
        terminal = history.read_text()
        history.write_text(json.dumps({"sacct": {completion["id"]: {"missing": True}}}))
        blocked = self.cli("-b", "slurm", "run", "c", env=env, success=False)
        self.assertIn(completion["name"], blocked)
        self.assertEqual(self.submissions(), before)
        self.assertFalse((self.work / "results/c/result.txt").exists())
        history.write_text(terminal)
        run = self.cli("-b", "slurm", "run", "a", env=env)
        self.assertIn("Submitted 1 job across 1 Task", run)
        self.settle()
        retry, = self.submissions()[len(before):]
        self.assertTrue(retry["name"].startswith("a__gwflow_complete__"))
        self.assertNotEqual(retry["name"], completion["name"])
        after = self.status("slurm", "a", env)
        self.assert_producer_computation_preserved(producer, after)
        run = self.cli("-b", "slurm", "run", "c", env=env)
        self.assertIn("Submitted 2 jobs across 1 Task", run)
        self.settle()
        self.assertEqual((self.work / "trace").read_text().splitlines(), ["a", "c", "c"])
        self.assertEqual((self.work / "results/c/result.txt").read_bytes(), b"a")

    def test_local_computation_retry_rechecks_its_prepared_consumers_producer(self):
        env, completion = self.failed_consumer_with_successful_preparation("local")
        self.overrides(completion, completion["name"], "COMPLETING")
        (self.work / "slurm-observations.json").rename(self.work / "slurm-observations-after-sacct.json")
        run = self.cli("-b", "local", "run", "c", env=env, success=False)
        self.assertIn(completion["name"], run)
        self.assertNoSubmissions(run)
        self.assertEqual((self.work / "trace").read_text().splitlines(), ["a", "c"])
        self.assertFalse((self.work / "results/c/result.txt").exists())
