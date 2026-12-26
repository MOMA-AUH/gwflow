"""Revalidate producer Completion submissions through the installed run command."""

import json
import shlex
import time

from support import LocalBackendTestCase
import test_managed_recovery
import test_slurm_identity


class SlurmAdmissionTests(LocalBackendTestCase):
    slurm_environment = test_managed_recovery.ManagedCoordinationTests.slurm_environment
    submissions = test_slurm_identity.SlurmIdentityTests.submissions

    def configure_workflow(self, producers=2):
        self.release = self.work / "release"
        gate = f"while [ ! -e {shlex.quote(str(self.release))} ]; do sleep .05; done; "
        (self.work / "workflow.py").write_text(
            "from gwflow import Task, Workflow, shell, task_template\n"
            "gwf = Workflow()\n"
            "@task_template\n"
            "def step(inputs):\n"
            "    task = Task(inputs=inputs)\n"
            "    job = task.target('compute', inputs=inputs, outputs=['value'])\n"
            "    if inputs:\n"
            "        sources = ' '.join('{i%d}' % i for i in range(len(inputs)))\n"
            "        job << shell('cat ' + sources + ' > value', **{f'i{i}': src for i, src in enumerate(inputs)})\n"
            "    else:\n"
            f"        job << {gate + 'printf x > value'!r}\n"
            "    task.retain('value', source=job.output('value'), path='value')\n"
            "    return task\n"
            f"producers = [gwf.task(step([]), alias=f'p{{i}}') for i in range({producers})]\n"
            "gwf.task(step([p.outputs['value'] for p in producers]), alias='consumer')\n"
        )

    def test_active_producer_checks_share_one_queue_and_accounting_batch_per_consumer_job(self):
        self.check_active_producers(2)

    def test_more_producers_and_unrelated_queue_rows_keep_the_same_query_counts(self):
        self.configure_workflow(6)
        # The fixture submits the first producer's held Completion as 10003.
        rows = [f"{i}|R|other{i}" for i in range(20000, 24096)]
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {"10003": {"extra_rows": rows}}}))
        self.check_active_producers(6)

    def test_existing_tracking_does_not_expand_producer_accounting_batches(self):
        env = self.slurm_environment()
        try:
            self.cli("-b", "slurm", "run", "p0", "p1", env=env)
            completions = [job["id"] for job in self.submissions() if "__gwflow_complete__" in job["name"]]
            tracking = self.work / ".gwf/slurm-backend-tracked.json"
            tracked = json.loads(tracking.read_text())
            tracked.update({f"unrelated{i}": str(i) for i in range(20000, 21024)})
            tracking.write_text(json.dumps(tracked))
            self.cli("-b", "slurm", "run", "consumer",
                     env={**env, "GWFLOW_TEST_RECORD_SLURM_QUERIES": "1"})
            queries = list(map(json.loads, (self.work / "slurm-queries.jsonl").read_text().splitlines()))
        finally:
            self.release.touch()
        batches = [q["args"] for q in queries if q["command"] == "sacct" and q["submitted"] > 6]
        self.assertEqual(len(batches), 2)
        for args in batches:
            self.assertCountEqual(args[args.index("--jobs") + 1].split(","), completions)
        self.finish()

    def test_cancellation_between_admissions_blocks_the_next_job_and_survives_expired_history(self):
        env = self.slurm_environment()
        # The first accounting batch sees both held Completions. The second
        # producer is cancelled before the consumer computation can be admitted.
        (self.work / "slurm-observations-after-sacct.json").write_text(json.dumps({
            "squeue": {"10006": {"missing": True}}, "sacct": {"10006": {"state": "CANCELLED"}}}))
        try:
            result = self.cli("-b", "slurm", "run", "consumer", "--details", env=env, success=False)
            jobs = self.submissions()
            self.assertEqual(len(jobs), 7)
            self.assertTrue(jobs[-1]["name"].startswith("consumer__gwflow_prepare__"))
            cancelled = jobs[5]["name"]
            self.assertTrue(cancelled.startswith("p1__gwflow_complete__"))
            self.assertIn(cancelled, result)
            self.assertIn("cannot satisfy its consumer: cancelled", result)
            (self.work / "forgotten-slurm-history").touch()
            preview = self.cli("-b", "slurm", "cancel", "p1", "--dry-run", "--details", env=env, success=False)
            self.assertIn(cancelled, preview)
            self.assertIn("p1__gwflow_complete: Recorded cancellation", preview)
        finally:
            self.release.touch()

    def test_active_name_under_another_id_blocks_checked_producer_without_accounting(self):
        self.configure(**{"backend.slurm.accounting_enabled": False})
        self.release.touch()
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", "p0", "p1", env=env)
        self.finish()
        jobs = self.submissions()
        completion = jobs[-1]
        # Planning can reuse both producers. A fresh live queue must veto
        # consumer admission even though both installations are complete.
        (self.work / "slurm-observations-after-squeue.json").write_text(json.dumps({
            "squeue": {completion["id"]: {"state": "RUNNING", "reported_id": "92999"}}}))
        run = self.cli("-b", "slurm", "run", "consumer", success=False,
                       env={**env, "GWFLOW_TEST_RECORD_SLURM_QUERIES": "1"})
        self.assertIn(completion["name"], run)
        self.assertNoSubmissions(run)
        self.assertEqual(self.submissions(), jobs)
        queries = list(map(json.loads, (self.work / "slurm-queries.jsonl").read_text().splitlines()))
        self.assertEqual({q["command"] for q in queries}, {"squeue"})

    def test_local_consumer_batches_saved_slurm_ids_after_earlier_submission_checks(self):
        self.release.touch()
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", "p0", "p1", env=env)
        self.finish()
        first, earlier = [job for job in self.submissions() if "__gwflow_complete__" in job["name"]]
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "sacct": {earlier["id"]: {"state": "CANCELLED"}}}))
        self.cli("-b", "slurm", "run", "p1", env=env)
        self.finish()
        replacement = self.submissions()[-1]
        self.assertNotEqual(replacement["id"], earlier["id"])
        (self.work / ".gwf/slurm-backend-tracked.json").write_text("{}")
        started = time.perf_counter()
        run = self.cli("-b", "local", "run", "consumer",
                       env={**env, "GWFLOW_TEST_RECORD_SLURM_QUERIES": "1"})
        elapsed = time.perf_counter() - started
        self.assertIn("Submitted 3 jobs across 1 Task", run)
        queries = list(map(json.loads, (self.work / "slurm-queries.jsonl").read_text().splitlines()))
        batches = [q["args"][q["args"].index("--jobs") + 1] if q["command"] == "sacct" else "queue"
                   for q in queries]
        print(f"\nLocal run {elapsed:.3f}s, Slurm queue and accounting IDs: {batches}")
        self.assertEqual(batches[-12:], ["queue", earlier["id"], "queue", first["id"] + "," + replacement["id"]] * 3)
        self.finish()
        self.assertEqual((self.work / "results/consumer/value").read_bytes(), b"xx")

    def check_active_producers(self, count):
        env = {**self.slurm_environment(), "GWFLOW_TEST_RECORD_SLURM_QUERIES": "1"}
        try:
            started = time.perf_counter()
            result = self.cli("-b", "slurm", "run", "consumer", env=env)
            elapsed = time.perf_counter() - started
            queries = list(map(json.loads, (self.work / "slurm-queries.jsonl").read_text().splitlines()))
        finally:
            self.release.touch()
        consumer_start = 3 * count
        self.assertIn(f"Submitted {consumer_start + 3} jobs across {count + 1} Tasks", result)
        jobs = self.submissions()
        self.assertEqual(len(jobs), consumer_start + 3)
        by_name = {job["name"].rsplit("__", 2)[0]: job for job in jobs}
        producers = [f"p{i}" for i in range(count)]
        completions = [by_name[f"{name}__gwflow_complete"]["id"] for name in producers]
        for task in [*producers, "consumer"]:
            expected = completions if task == "consumer" else []
            for local in ("gwflow_prepare", "compute", "gwflow_complete"):
                job = by_name[f"{task}__{local}"]
                dependencies = [arg for arg in job["args"] if arg.startswith("--dependency=")]
                self.assertEqual(dependencies, ["--dependency=afterok:" + ":".join(expected)] if expected else [])
                expected = [job["id"]]
        print(f"\nSlurm run {elapsed:.3f}s, scheduler queries by submitted job count: "
              f"{[(q['submitted'], q['command']) for q in queries]}")
        # Fresh attempts have no earlier submissions. The initial dispatch
        # query precedes all sbatch calls, then only consumer admissions query.
        admissions = [consumer_start, consumer_start + 1, consumer_start + 2]
        self.assertEqual([q["submitted"] for q in queries if q["command"] == "squeue"], [0, *admissions])
        accounting = [q for q in queries if q["command"] == "sacct"]
        self.assertEqual([q["submitted"] for q in accounting], admissions)
        for query in accounting:
            args = query["args"]
            self.assertCountEqual(args[args.index("--jobs") + 1].split(","), completions)
        self.finish()
        self.assertEqual((self.work / "results/consumer/value").read_bytes(), b"x" * count)
