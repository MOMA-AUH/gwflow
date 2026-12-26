"""Revalidate producer Completion submissions through the installed run command."""

import json
import shlex
import time

from record_fixtures import record_path, remove_record
from support import LocalBackendTestCase
import test_managed_recovery


def accounting_ids(query):
    args = query["args"]
    return args[args.index("--jobs") + 1].split(",")


def report_timings(label, queries):
    for command in ("squeue", "sacct"):
        timings = [round(q["seconds"], 6) for q in queries if q["command"] == command]
        print(f"{label} {command} ({len(timings)} calls, seconds): {timings}")


class SlurmAdmissionTests(LocalBackendTestCase):
    slurm_environment = test_managed_recovery.ManagedCoordinationTests.slurm_environment

    def configure_workflow(self, **options):
        producers = options.get("producers", 2)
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

    def slurm_records(self, name):
        return list(map(json.loads, (self.work / f"slurm-{name}.jsonl").read_text().splitlines()))

    def completed_producers(self):
        self.release.touch()
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", "p0", "p1", env=env)
        self.finish()
        return env

    def measured_run(self, env, backend="slurm", *, success=True):
        started = time.perf_counter()
        run = self.cli("-b", backend, "run", "consumer", success=success,
                       env={**env, "GWFLOW_TEST_RECORD_SLURM_QUERIES": "1"})
        print(f"\n{backend} run {time.perf_counter() - started:.3f}s")
        return run, self.slurm_records("queries")

    def test_active_producer_checks_share_one_queue_and_accounting_batch_per_consumer_job(self):
        self.check_active_producers(2)

    def test_more_producers_and_unrelated_queue_rows_keep_the_same_query_counts(self):
        self.configure_workflow(producers=6)
        # The fixture submits the first producer's held Completion as 10003.
        rows = [f"{i}|R|other{i}" for i in range(20000, 24096)]
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {"10003": {"extra_rows": rows}}}))
        self.check_active_producers(6)

    def test_existing_tracking_does_not_expand_producer_accounting_batches(self):
        env = self.slurm_environment()
        try:
            self.cli("-b", "slurm", "run", "p0", "p1", env=env)
            completions = [job["id"] for job in self.slurm_records("submitted") if "__gwflow_complete__" in job["name"]]
            tracking = self.work / ".gwf/slurm-backend-tracked.json"
            tracked = json.loads(tracking.read_text())
            tracked.update({f"unrelated{i}": str(i) for i in range(20000, 21024)})
            tracking.write_text(json.dumps(tracked))
            _, queries = self.measured_run(env)
        finally:
            self.release.touch()
        batches = [accounting_ids(q) for q in queries if q["command"] == "sacct" and q["submitted"] > 6]
        self.assertEqual(len(batches), 2)
        for batch in batches:
            self.assertCountEqual(batch, completions)
        self.finish()

    def test_cancellation_between_admissions_blocks_the_next_job_and_survives_expired_history(self):
        env = self.slurm_environment()
        # The first accounting batch sees both held Completions. The second
        # producer is cancelled before the consumer computation can be admitted.
        (self.work / "slurm-observations-after-sacct.json").write_text(json.dumps({
            "squeue": {"10006": {"missing": True}}, "sacct": {"10006": {"state": "CANCELLED"}}}))
        try:
            result = self.cli("-b", "slurm", "run", "consumer", "--details", env=env, success=False)
            jobs = self.slurm_records("submitted")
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

    def test_exact_cancellation_is_recorded_even_while_accounting_is_unavailable(self):
        env = self.slurm_environment()
        # One exact terminal row remains visible in the live snapshot while
        # accounting fails for the batch. Never admit the consumer on error.
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {"10006": {"reported_state": "CA"}}}))
        (self.work / "sacct-error").touch()
        try:
            result = self.cli("-b", "slurm", "run", "consumer", env=env, success=False)
            self.assertIn("Controlled scheduler query failure", result)
            self.assertEqual(len(self.slurm_records("submitted")), 6)
            (self.work / "sacct-error").unlink()
            (self.work / "forgotten-slurm-history").touch()
            preview = self.cli("-b", "slurm", "cancel", "p1", "--dry-run", "--details", env=env, success=False)
            self.assertIn("p1__gwflow_complete: Recorded cancellation", preview)
        finally:
            self.release.touch()

    def test_active_name_under_another_id_overrides_lagging_accounting(self):
        env = self.slurm_environment()
        # Accounting still has a pending row for the original ID, while the
        # live queue reports that exact Submission name under a different ID.
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {"10006": {"reported_id": "92999"}}}))
        try:
            result = self.cli("-b", "slurm", "run", "consumer", env=env, success=False)
            jobs = self.slurm_records("submitted")
            self.assertEqual(len(jobs), 6)
            self.assertIn(jobs[-1]["name"], result)
        finally:
            self.release.touch()

    def test_active_name_under_another_id_blocks_checked_producer_without_accounting(self):
        self.configure(**{"backend.slurm.accounting_enabled": False})
        env = self.completed_producers()
        jobs = self.slurm_records("submitted")
        completion = jobs[-1]
        # Planning can reuse both producers. A fresh live queue must veto
        # consumer admission even though both installations are complete.
        (self.work / "slurm-observations-after-squeue.json").write_text(json.dumps({
            "squeue": {completion["id"]: {"state": "RUNNING", "reported_id": "92999"}}}))
        run, queries = self.measured_run(env, success=False)
        self.assertIn(completion["name"], run)
        self.assertNoSubmissions(run)
        self.assertEqual(self.slurm_records("submitted"), jobs)
        self.assertEqual({q["command"] for q in queries}, {"squeue"})

    def test_local_consumer_batches_tracked_ids_when_completion_acknowledgements_are_missing(self):
        env = self.completed_producers()
        completions = [job for job in self.slurm_records("submitted") if "__gwflow_complete__" in job["name"]]
        for job in completions:
            task, _, _, token = job["name"].split("__")
            remove_record(record_path(self.work, task, f"admissions/{token}/ack.json"))
        _, queries = self.measured_run(env, "local")
        batches = [accounting_ids(q) if q["command"] == "sacct" else "queue" for q in queries]
        self.assertEqual(batches[-6:], ["queue", [job["id"] for job in completions]] * 3)
        self.finish()

    def test_local_consumer_batches_saved_slurm_ids_after_earlier_submission_checks(self):
        env = self.completed_producers()
        first, earlier = [job for job in self.slurm_records("submitted") if "__gwflow_complete__" in job["name"]]
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "sacct": {earlier["id"]: {"state": "CANCELLED"}}}))
        self.cli("-b", "slurm", "run", "p1", env=env)
        self.finish()
        replacement = self.slurm_records("submitted")[-1]
        self.assertNotEqual(replacement["id"], earlier["id"])
        (self.work / ".gwf/slurm-backend-tracked.json").write_text("{}")
        run, queries = self.measured_run(env, "local")
        self.assertIn("Submitted 3 jobs across 1 Task", run)
        batches = [accounting_ids(q) if q["command"] == "sacct" else "queue" for q in queries]
        self.assertEqual(batches[-12:], ["queue", [earlier["id"]], "queue", [first["id"], replacement["id"]]] * 3)
        report_timings("planning", queries[:-12])
        report_timings("history", [q for i, q in enumerate(queries[-12:]) if i % 4 < 2])
        report_timings("producer", [q for i, q in enumerate(queries[-12:]) if i % 4 >= 2])
        self.finish()
        self.assertEqual((self.work / "results/consumer/value").read_bytes(), b"xx")

    def check_active_producers(self, count):
        try:
            result, queries = self.measured_run(self.slurm_environment())
        finally:
            self.release.touch()
        consumer_start = 3 * count
        self.assertIn(f"Submitted {consumer_start + 3} jobs across {count + 1} Tasks", result)
        jobs = self.slurm_records("submitted")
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
        print(f"sbatch ({len(jobs)} calls, seconds): {[round(job['seconds'], 6) for job in jobs]}")
        report_timings("before dispatch", [q for q in queries if q["submitted"] == 0])
        report_timings("producer", [q for q in queries if q["submitted"] > 0])
        # Fresh attempts have no earlier submissions. The initial dispatch
        # query precedes all sbatch calls, then only consumer admissions query.
        admissions = [consumer_start, consumer_start + 1, consumer_start + 2]
        self.assertEqual([q["submitted"] for q in queries if q["command"] == "squeue"], [0, *admissions])
        accounting = [q for q in queries if q["command"] == "sacct"]
        self.assertEqual([q["submitted"] for q in accounting], admissions)
        for query in accounting:
            self.assertCountEqual(accounting_ids(query), completions)
        self.finish()
        self.assertEqual((self.work / "results/consumer/value").read_bytes(), b"x" * count)
