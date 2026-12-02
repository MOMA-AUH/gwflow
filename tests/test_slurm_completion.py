"""Cross-backend Completion through installed commands and real local workers."""

import json
import shlex

from support import LocalBackendTestCase
import test_fresh
import test_managed_recovery
import test_slurm_identity


class SlurmCompletionTests(LocalBackendTestCase):
    configure_workflow = test_fresh.FreshAttemptTests.configure_workflow
    slurm_environment = test_managed_recovery.ManagedCoordinationTests.slurm_environment
    overrides = test_slurm_identity.SlurmIdentityTests.overrides
    submissions = test_slurm_identity.SlurmIdentityTests.submissions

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
        self.assertEqual(after["attempt_id"], producer["attempt_id"])
        self.assertEqual(after["next_action"], "reuse")
        self.assertEqual([job["submission_name"] for job in after["jobs"][:-1]],
                         [job["submission_name"] for job in producer["jobs"][:-1]])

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

    def test_local_admission_rechecks_a_reused_producer_before_submitting_its_consumer(self):
        env, completion = self.completed_producer()
        self.overrides(completion, completion["name"], "CANCELLED")
        (self.work / "slurm-observations.json").rename(self.work / "slurm-observations-after-sacct.json")
        run = self.cli("-b", "local", "run", "c", env=env, success=False)
        self.assertIn(completion["name"], run)
        self.assertNoSubmissions(run)
        self.assertEqual((self.work / "trace").read_text(), "a\n")
        self.assertFalse((self.work / "results/c/result.txt").exists())

    def test_local_computation_retry_rechecks_its_prepared_consumers_producer(self):
        permit = self.work / "permit"
        self.configure_workflow(consumer_command=f"test -f {shlex.quote(str(permit))} || exit 7; cat {{source}} > {{out}}")
        env, completion = self.completed_producer()
        self.cli("-b", "local", "run", "c", env=env)
        self.settle()
        failed = self.status("local", "c", env)
        self.assertEqual([job["state"] for job in failed["jobs"][:2]], ["completed", "failed"])
        permit.touch()
        self.overrides(completion, completion["name"], "COMPLETING")
        (self.work / "slurm-observations.json").rename(self.work / "slurm-observations-after-sacct.json")
        run = self.cli("-b", "local", "run", "c", env=env, success=False)
        self.assertIn(completion["name"], run)
        self.assertNoSubmissions(run)
        self.assertEqual((self.work / "trace").read_text().splitlines(), ["a", "c"])
        self.assertFalse((self.work / "results/c/result.txt").exists())
