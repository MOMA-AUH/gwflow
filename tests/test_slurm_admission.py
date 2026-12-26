"""Revalidate producer Completion submissions through the installed run command."""

import json
import shlex
import shutil
import time

from record_fixtures import record_path, remove_record
from support import FIXTURES, LocalBackendTestCase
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
            f"    args = {options.get('consumer_args', [])!r} if inputs else []\n"
            "    job = task.target('compute', inputs=inputs, outputs=['value'], slurm_args=args)\n"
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

    def measured_run(self, env, backend="slurm", *, strict=False, success=True):
        options = ["--strict-admission"] if strict else []
        started = time.perf_counter()
        run = self.cli("-b", backend, "run", "consumer", *options, success=success,
                       env={**env, "GWFLOW_TEST_RECORD_SLURM_QUERIES": "1"})
        print(f"\n{backend} run {options} {time.perf_counter() - started:.3f}s")
        return run, self.slurm_records("queries")

    def test_fresh_consumer_uses_both_acknowledged_completions_without_more_queries(self):
        self.check_active_producers(2, strict=False)

    def test_composite_waits_for_child_and_reader_waits_for_both_completions(self):
        shutil.copy(FIXTURES / "composites.py", self.work / "library.py")
        gate = f"while [ ! -e {shlex.quote(str(self.release))} ]; do sleep .05; done; "
        (self.work / "workflow.py").write_text(
            "from gwflow import Workflow\n"
            "from library import Inner, Left\n"
            "gwf = Workflow()\n"
            f"inner = gwf.task(Inner('input.txt', trace={gate!r}))\n"
            "gwf.task(Left(inner.outputs['value']), alias='consumer')\n"
        )
        env = self.slurm_environment()
        try:
            run, queries = self.measured_run(env)
            self.assertIn("Submitted 8 jobs across 3 Tasks", run)
            self.assertEqual([(q["command"], q["submitted"]) for q in queries], [("squeue", 0)])
            _, _, child, prepare, complete, reader, _, _ = self.slurm_records("submitted")
            self.assertTrue(prepare["name"].startswith("Inner__gwflow_prepare__"))
            self.assertTrue(complete["name"].startswith("Inner__gwflow_complete__"))
            self.assertTrue(reader["name"].startswith("consumer__gwflow_prepare__"))
            self.assertIn("--dependency=afterok:" + child["id"], prepare["args"])
            self.assertIn("--dependency=afterok:" + prepare["id"], complete["args"])
            self.assertIn(f"--dependency=afterok:{complete['id']}:{child['id']}", reader["args"])
        finally:
            self.release.touch()
        self.finish()
        self.assertEqual((self.work / "results/consumer/value.txt").read_text(), "hello\n")
        self.assertNoSubmissions(self.cli("-b", "slurm", "run", "consumer", env=env))

    def test_strict_producer_checks_share_one_queue_and_accounting_batch_per_consumer_job(self):
        self.check_active_producers(2, strict=True)

    def test_more_producers_and_unrelated_queue_rows_keep_the_same_strict_query_counts(self):
        self.check_larger_graph(strict=True)

    def test_more_producers_need_no_additional_frontend_queries_by_default(self):
        self.check_larger_graph(strict=False)

    def check_larger_graph(self, *, strict):
        self.configure_workflow(producers=6, consumer_args=["-pdebug", "--account=department"])
        # The fixture submits the first producer's held Completion as 10003.
        rows = [f"{i}|R|other{i}" for i in range(20000, 24096)]
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {"10003": {"extra_rows": rows}}}))
        self.check_active_producers(6, strict=strict)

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

    def test_dependency_override_on_computation_requires_checks_from_preparation(self):
        # A later sbatch option could bypass preparation. Check both producers
        # even before admitting the first job of that consumer.
        self.configure_workflow(consumer_args=["--dependency=afterok:10001"])
        self.check_recycled_id()

    def test_short_dependency_override_combined_with_verbose_requires_checks(self):
        self.configure_workflow(consumer_args=["-vdafterok:10001"])
        self.check_recycled_id()

    def test_conflicting_tracking_requires_a_fresh_identity_check(self):
        (self.work / ".gwf").mkdir(exist_ok=True)
        (self.work / ".gwf/slurm-backend-tracked.json").write_text(json.dumps({"another-submission": "10006"}))
        self.check_recycled_id()

    def test_strict_admission_detects_a_recycled_id_before_preparation(self):
        self.check_recycled_id("--strict-admission")

    def test_duplicate_acknowledged_ids_cannot_identify_both_producers(self):
        # Slurm has already returned 10003 for p0. Its queue record cannot
        # establish p1's identity even if a second acknowledgement repeats it.
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "sbatch": {"10006": {"reported_id": "10003"}}}))
        try:
            result, queries = self.measured_run(self.slurm_environment(), success=False)
            jobs = self.slurm_records("submitted")
            self.assertEqual(len(jobs), 6)
            self.assertIn(jobs[-1]["name"], result)
            self.assertIn(6, [q["submitted"] for q in queries if q["command"] == "squeue"])
        finally:
            self.release.touch()

    def test_one_inherited_producer_requires_rechecking_both_completions(self):
        self.check_recycled_id(inherit=True)

    def check_recycled_id(self, *options, inherit=False):
        env = self.slurm_environment()
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {"10006": {"name": "another-submission"}}}))
        try:
            if inherit:
                self.cli("-b", "slurm", "run", "p0", env=env)
            result = self.cli("-b", "slurm", "run", "consumer", *options, env=env, success=False)
            jobs = self.slurm_records("submitted")
            self.assertEqual(len(jobs), 6)
            self.assertIn(jobs[-1]["name"], result)
        finally:
            self.release.touch()

    def test_lost_producer_acknowledgement_interrupts_submission_and_blocks_retry(self):
        self.check_lost_acknowledgement()

    def test_malformed_preparation_id_cannot_become_two_computation_dependencies(self):
        self.check_invalid_id("10007", "10001:10002", "consumer__gwflow_prepare")

    def test_cluster_qualified_acknowledgement_cannot_authorize_a_local_dependency(self):
        self.check_invalid_id("10006", "10006;other", "p1__gwflow_complete")

    def test_strict_admission_reports_empty_final_completion_id_as_unconfirmed(self):
        self.check_invalid_id("10009", "", "consumer__gwflow_complete", "--strict-admission")

    def check_invalid_id(self, actual, reported, name, *options):
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "sbatch": {actual: {"reported_id": reported}}}))
        env = self.slurm_environment()
        try:
            result = self.cli("-b", "slurm", "run", "consumer", *options, env=env, success=False)
            self.assertIn("Slurm did not return a supported numeric job ID", result)
            self.assertIn(name + ": acceptance unconfirmed", result)
            jobs = self.slurm_records("submitted")
            self.assertEqual(jobs[-1]["id"], actual)
            retry = self.cli("-b", "slurm", "run", "consumer", *options, env=env, success=False)
            self.assertIn(jobs[-1]["name"], retry)
            self.assertEqual(self.slurm_records("submitted"), jobs)
        finally:
            self.release.touch()

    def test_sbatch_rejection_does_not_retry_without_the_required_dependency(self):
        # The acknowledged ID is unavailable to sbatch when preparation asks
        # to wait for it. Never fall back to a submission without afterok.
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "sbatch": {"10006": {"reported_id": "92999"}}}))
        try:
            result = self.cli("-b", "slurm", "run", "consumer", env=self.slurm_environment(), success=False)
            self.assertIn("Invalid controlled Slurm job identifier: 92999", result)
            self.assertIn("consumer__gwflow_prepare: acceptance unconfirmed", result)
            self.assertEqual(len(self.slurm_records("submitted")), 6)
        finally:
            self.release.touch()

    def test_strict_admission_also_stops_on_a_lost_acknowledgement(self):
        self.check_lost_acknowledgement("--strict-admission")

    def check_lost_acknowledgement(self, *options):
        env = self.slurm_environment()
        try:
            run = self.cli("-b", "slurm", "run", "consumer", *options, success=False,
                           env={**env, "GWFLOW_TEST_SLURM_LOSE_ACK": "p1__gwflow_complete"})
            self.assertIn("lost Slurm acknowledgement", run)
            self.assertIn("p1__gwflow_complete: acceptance unconfirmed", run)
            jobs = self.slurm_records("submitted")
            self.assertEqual(len(jobs), 6)
            retry = self.cli("-b", "slurm", "run", "consumer", *options, env=env, success=False)
            self.assertIn(jobs[-1]["name"], retry)
            self.assertEqual(self.slurm_records("submitted"), jobs)
        finally:
            self.release.touch()

    def test_cancellation_between_admissions_blocks_the_next_job_and_survives_expired_history(self):
        env = self.slurm_environment()
        # The first accounting batch sees both held Completions. The second
        # producer is cancelled before the consumer computation can be admitted.
        (self.work / "slurm-observations-after-sacct.json").write_text(json.dumps({
            "squeue": {"10006": {"missing": True}}, "sacct": {"10006": {"state": "CANCELLED"}}}))
        try:
            result = self.cli("-b", "slurm", "run", "consumer", "--strict-admission", "--details",
                              env=env, success=False)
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

    def test_failed_compaction_after_admission_blocks_the_consumer_until_retry(self):
        self.check_late_failure()

    def test_worker_refuses_damaged_producer_output_despite_successful_dependencies(self):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"gate_before_preparation": True}))
        env = self.slurm_environment()
        try:
            self.cli("-b", "slurm", "run", "consumer",
                     env={**env, "GWFLOW_TEST_SLURM_JOB_FAULT": "consumer__gwflow_prepare"})
            self.release.touch()
            self.wait_for((self.work / "preparation-held").exists)
            (self.work / "results/p1/value").write_text("damaged")
        finally:
            self.release.touch()
            (self.work / "preparation-release").touch()
        self.settle()
        logs = self.cli("-b", "slurm", "logs", "consumer__gwflow_prepare", "--stderr", "--no-pager", env=env)
        self.assertIn("Expected producer p1", logs)
        self.assertFalse((self.work / "results/consumer/value").exists())

    def test_strict_admission_also_requires_compaction_and_rechecks_at_retry(self):
        self.check_late_failure("--strict-admission")

    def check_late_failure(self, *options):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"compaction_fault": "error-during-deletion"}))
        env = self.slurm_environment()
        try:
            run = self.cli("-b", "slurm", "run", "consumer", *options,
                           env={**env, "GWFLOW_TEST_SLURM_JOB_FAULT": "p1__gwflow_complete"})
            self.assertIn("Submitted 9 jobs across 3 Tasks", run)
        finally:
            self.release.touch()
        self.settle()
        self.assertEqual((self.work / "results/p1/value").read_bytes(), b"x")
        self.assertFalse((self.work / "results/consumer/value").exists())
        preview = self.cli("-b", "slurm", "run", "consumer", "--dry-run", env=env)
        self.assertIn("compaction", preview)
        self.assertNotRegex(preview, r"Task consumer\s+Reuse")

        run = self.cli("-b", "slurm", "run", "consumer", *options,
                       env={**env, "GWFLOW_TEST_RECORD_SLURM_QUERIES": "1"})
        self.assertIn("Submitted 4 jobs across 2 Tasks", run)
        self.settle()
        jobs = self.slurm_records("submitted")
        completion = jobs[9]
        self.assertTrue(completion["name"].startswith("p1__gwflow_complete__"))
        expected = [jobs[2]["id"], completion["id"]]
        checks = [q["submitted"] for q in self.slurm_records("queries")
                  if q["command"] == "sacct" and accounting_ids(q) == expected]
        self.assertEqual(checks, [10, 11, 12])
        self.assertEqual((self.work / "results/consumer/value").read_bytes(), b"xx")
        self.assertNoSubmissions(self.cli("-b", "slurm", "run", "consumer", *options, env=env))

    def test_exact_cancellation_is_recorded_even_while_accounting_is_unavailable(self):
        env = self.slurm_environment()
        # One exact terminal row remains visible in the live snapshot while
        # accounting fails for the batch. Never admit the consumer on error.
        (self.work / "slurm-observations.json").write_text(json.dumps({
            "squeue": {"10006": {"reported_state": "CA"}}}))
        (self.work / "sacct-error").touch()
        try:
            result = self.cli("-b", "slurm", "run", "consumer", "--strict-admission", env=env, success=False)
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
            result = self.cli("-b", "slurm", "run", "consumer", "--strict-admission", env=env, success=False)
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

    def check_active_producers(self, count, *, strict):
        env = self.slurm_environment()
        try:
            result, queries = self.measured_run(env, strict=strict)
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
        # query precedes all sbatch calls. Only strict mode queries again.
        admissions = [consumer_start, consumer_start + 1, consumer_start + 2] if strict else []
        self.assertEqual([q["submitted"] for q in queries if q["command"] == "squeue"], [0, *admissions])
        accounting = [q for q in queries if q["command"] == "sacct"]
        self.assertEqual([q["submitted"] for q in accounting], admissions)
        for query in accounting:
            self.assertCountEqual(accounting_ids(query), completions)
        self.finish()
        self.assertEqual((self.work / "results/consumer/value").read_bytes(), b"x" * count)
        options = ["--strict-admission"] if strict else []
        reuse = self.cli("-b", "slurm", "run", "consumer", *options, env=env)
        self.assertNoSubmissions(reuse)
        self.assertEqual(self.slurm_records("submitted"), jobs)
        for task in [*producers, "consumer"]:
            self.assertRegex(reuse, rf"Task {task}\s+Reuse\s+")
