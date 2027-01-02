"""Composition through named retained references and ordinary CLI execution."""

from collections import Counter
import json
import shlex
import shutil

from gwf.exceptions import WorkflowError

from gwflow.attempts import submission_records
from gwflow.attempts.store import Store

from record_fixtures import read_record, record_path, remove_record, selected_attempt_directory, write_record
from support import TASK_FACTORY, FIXTURES, LocalBackendTestCase
import test_managed_recovery


class TaskDependencyTests(LocalBackendTestCase):
    workers = 4
    slurm_environment = test_managed_recovery.ManagedCoordinationTests.slurm_environment
    inject = test_managed_recovery.ManagedCoordinationTests.inject

    def configure_workflow(self, *, consumer=True):
        trace = shlex.quote(str(self.work / "trace"))
        declaration = (
            TASK_FACTORY + "from gwflow import Task, Workflow, shell\n"
            "gwf = Workflow(results_root='retained data')\n"
            "producer = empty_task(inputs=[])\n"
            "target = producer.target('compute', inputs=[], outputs=['private.txt'])\n"
            f"target << {'echo producer >> ' + trace + '; printf data > private.txt'!r}\n"
            "producer.retain('value', source=target.output('private.txt'), path='nested/public.txt')\n"
            "a = gwf.task(producer, alias='a', result_dir='first producer')\n"
            "b = gwf.task(producer, alias='b', result_dir='second producer')\n"
        )
        if consumer:
            declaration += (
                "consumer = empty_task(inputs=[a.outputs['value'], b.outputs['value']])\n"
                "combine = consumer.target('combine', inputs=consumer.inputs, outputs=['combined.txt'])\n"
                f"combine << shell({'echo consumer >> ' + trace + '; cat {a} {b} > {out}'!r}, a=a.outputs['value'], b=b.outputs['value'], out=combine.output('combined.txt'))\n"
                "consumer.retain('combined', source=combine.output('combined.txt'), path='result.txt')\n"
                "gwf.task(consumer, alias='c')\n"
            )
        (self.work / "workflow.py").write_text(declaration)

    def test_new_consumer_uses_retained_producers_after_work_removal(self):
        self.configure_workflow(consumer=False)
        self.run_complete()
        for name in ("a", "b"):
            shutil.rmtree(self.work / "work" / name)
        self.configure_workflow()
        self.run_complete()
        self.assertEqual((self.work / "retained data/c/result.txt").read_text(), "datadata")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"producer": 2, "consumer": 1})
        for name in ("a", "b"):
            self.assertFalse((self.work / "work" / name).exists())
        self.assertEqual(self.cli("run", "--dry-run").count("Reuse"), 3)
        self.cli("run")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"producer": 2, "consumer": 1})

    def run_with_fault(self, job, **options):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps(options))
        self.cli("-b", "recovery_fixture", "run", env=self.inject(job_fault="c__" + job))

    def test_recovered_consumer_continues_from_a_preparation_without_outcome(self):
        """Its Input baseline shows that it succeeded. To check this, the next job looks at both producers."""
        self.run_complete("a", "b")
        self.run_with_fault("gwflow_prepare", crash_after_baseline=True)
        self.settle()
        store = Store(self.work, results_root="retained data")
        attempt = store.recorded_current("c")
        intents = {local: submission_records.read_intent(store, attempt, local) for local in attempt["jobs"]}
        preparation = intents["gwflow_prepare"]
        self.assertFalse(store.exists(attempt, f"admissions/{preparation['admission']}/outcome.json"))
        # Simulate the scheduler's history expiring before recovery.
        env = self.inject(submission_states={intent["submission"]: "UNKNOWN" for intent in intents.values()})
        self.cli("-b", "recovery_fixture", "recover", "c", env=env)
        retry = self.cli("-b", "recovery_fixture", "run", "--details", env=env)
        self.assertIn("c__combine: confirmed submitted", retry)
        self.assertNotIn("c__gwflow_prepare: confirmed submitted", retry)
        self.settle()
        self.assertTrue(store.execution_ready(store.recorded_current("c")))
        self.assertEqual((self.work / "retained data/c/result.txt").read_text(), "datadata")
        self.assertCountEqual((self.work / "trace").read_text().splitlines(), ["producer", "producer", "consumer"])

    def test_dependency_needs_matching_success_evidence(self):
        self.run_complete()
        store = Store(self.work, results_root="retained data")
        attempt = store.recorded_current("c")
        intent = submission_records.read_intent(store, attempt, "combine")
        preparation, = intent["dependencies"]
        replaced = {**preparation, "job": "other"}
        with self.assertRaisesRegex(WorkflowError, "execution generation was replaced"):
            submission_records.require_dependencies(store, attempt, {"dependencies": [replaced]})
        admission = f"admissions/{preparation['admission']}/"
        saved = {name: read_record(record_path(self.work, "c", name))
                 for name in (admission + "intent.json", admission + "outcome.json", "inputs.json")}
        submission, outcome, baseline = saved.values()
        for title, changes, problem in (
            ("recorded outcome", {"inputs.json": None}, None),
            ("matching baseline", {admission + "outcome.json": None}, None),
            ("no evidence", {admission + "outcome.json": None, "inputs.json": None}, "lacks checked success"),
            ("failed outcome", {admission + "outcome.json": {**outcome, "state": "failed"}, "inputs.json": None},
             "lacks checked success"),
            ("baseline of another admission", {admission + "outcome.json": None,
                                               "inputs.json": {**baseline, "admission": "0" * 32}}, "lacks checked success"),
            ("baseline of other producers", {admission + "outcome.json": None,
                                             "inputs.json": {**baseline, "producers": {}}}, "lacks checked success"),
            ("another generation", {admission + "intent.json": {**submission, "submission": "other"}},
             "generation does not match"),
        ):
            with self.subTest(title):
                for name, record in {**saved, **changes}.items():
                    path = selected_attempt_directory(self.work, "c") / name
                    if record is not None:
                        write_record(path, record)
                    elif read_record(path) is not None:
                        remove_record(path)
                if problem is None:
                    submission_records.require_dependencies(store, attempt, intent)
                else:
                    with self.assertRaisesRegex(WorkflowError, problem):
                        submission_records.require_dependencies(store, attempt, intent)

    def test_completion_retries_empty_target_of_another_producer_reader(self):
        self.run_complete("a", "b")
        store = Store(self.work, results_root="retained data")
        with store.records(store.recorded_current("a")).access() as reader:
            peer = reader.marker.name
            self.run_with_fault("gwflow_complete", empty_reader=peer)
            self.finish()
            self.assertEqual((self.work / "empty-reader").read_text(), peer)
        self.assertEqual((self.work / "retained data/c/result.txt").read_text(), "datadata")
        reuse = self.cli("run")
        self.assertNoSubmissions(reuse)
        self.assertEqual(reuse.count("Reuse"), 3)
        self.assertCountEqual((self.work / "trace").read_text().splitlines(), ["producer", "producer", "consumer"])
        self.assertFalse(list(self.work.rglob(".record-access-*")))

    def test_completion_can_finish_after_direct_producer_inspection_fails(self):
        self.check_completion_after_inspection_failure("a")

    def test_completion_explains_unreadable_producer_directory(self):
        self.run_with_fault("gwflow_complete", gate_before_preparation=True)
        self.wait_for(lambda: (self.work / "preparation-held").exists())
        producer = selected_attempt_directory(self.work, "a").parents[1]
        mode = producer.stat().st_mode
        try:
            producer.chmod(0)
            (self.work / "preparation-release").touch()
            self.settle()
        finally:
            producer.chmod(mode)
        self.assertFalse((self.work / "retained data/c").exists())
        self.assert_inspection_failure("[Errno 13]")

    def test_completion_can_finish_after_transitive_producer_inspection_fails(self):
        # A transitive producer is checked after the consumer's own Input
        # baseline has been read and its direct producer paths resolved.
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("producer = empty_task(inputs=[])",
            "source = empty_task(inputs=[])\n"
            "target = source.target('seed', inputs=[], outputs=['seed.txt'])\n"
            "target << 'touch seed.txt'\n"
            "source.retain('seed', source=target.output('seed.txt'), path='seed.txt')\n"
            "root = gwf.task(source, alias='root')\n"
            "producer = empty_task(inputs=[root.outputs['seed']])"))
        self.check_completion_after_inspection_failure("root")

    def assert_inspection_failure(self, cause):
        log = self.cli("logs", "c__gwflow_complete", "--stderr", "--no-pager")
        self.assertIn(cause, log)
        self.assertNotIn("Traceback", log)
        self.assertNotIn("fresh attempt", log)
        self.assertNotIn("inputs changed", log)
        self.assertIn("Cannot check External inputs after preparation", log)
        self.assertIn("Resolve the cause", log)
        self.assertIn("gwflow run --dry-run", log)

    def check_completion_after_inspection_failure(self, producer):
        self.run_with_fault("gwflow_complete", gate_before_preparation=True)
        self.wait_for(lambda: (self.work / "preparation-held").exists())
        try:
            attempts = self.task_attempts()
            marker = selected_attempt_directory(self.work, producer) / (".record-access-r-" + "0" * 32)
            marker.symlink_to("malformed")
        finally:
            (self.work / "preparation-release").touch()
        self.settle()
        self.assertFalse((self.work / "retained data/c").exists())
        cause = f"Malformed attempt record access owner: {marker.name}"
        blocked = self.cli("run", "--dry-run", success=False)
        self.assertIn(cause, blocked)
        self.assertNotRegex(blocked, r"Task c\s+Reuse\s+")
        self.assertNotIn("Would submit c__gwflow_complete", blocked)
        marker.unlink()
        self.assert_inspection_failure(cause)

        preview = self.cli("run", "--dry-run", "--details")
        self.assertRegex(preview, r"Task c\s+Finish\s+")
        self.assertIn("Attempt: " + attempts["c"], preview)
        self.assertIn("Would submit c__gwflow_complete", preview)
        self.assertNextAction("c", "finish", "completion_pending")
        retry = self.cli("run", "--details")
        self.assertIn("Submitted 1 job across 1 Task", retry)
        self.assertIn("c__gwflow_complete: confirmed submitted", retry)
        self.settle()
        self.assertEqual((self.work / "retained data/c/result.txt").read_text(), "datadata")
        self.assertEqual(self.task_attempts(), attempts)
        reuse = self.cli("run")
        self.assertNoSubmissions(reuse)
        self.assertEqual(reuse.count("Reuse"), len(attempts))
        self.assertCountEqual((self.work / "trace").read_text().splitlines(), ["producer", "producer", "consumer"])

    def test_slurm_preparation_waits_for_complete_independent_producers(self):
        release = self.work / "release-producers"
        workflow = self.work / "workflow.py"
        trace = shlex.quote(str(self.work / "trace"))
        wait = f"echo tail >> {trace}; while [ ! -e {shlex.quote(str(release))} ]; do sleep 0.025; done; printf tail > tail.txt"
        workflow.write_text(workflow.read_text().replace("producer.retain(",
            "tail = producer.target('tail', inputs=[], outputs=['tail.txt'])\n" + f"tail << {wait!r}\nproducer.retain("))
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=env)
        try:
            self.wait_for(lambda: (self.work / "trace").exists() and Counter((self.work / "trace").read_text().splitlines())["tail"] == 2)
            records = [json.loads(line) for line in (self.work / "slurm-submitted.jsonl").read_text().splitlines()]
            def submitted(prefix):
                return next(item for item in records if item["name"].startswith(prefix + "__"))
            producer_ids = [submitted(name + "__gwflow_complete")["id"] for name in ("a", "b")]
            self.assertIn("--dependency=afterok:" + ":".join(producer_ids), submitted("c__gwflow_prepare")["args"])
            self.assertNotIn("consumer", (self.work / "trace").read_text().splitlines())
            self.assertFalse((self.work / "retained data/first producer").exists())
            explanation = self.cli("-b", "slurm", "run", "--dry-run", "--details", env=env)
            self.assertIn("Expected producer a:", explanation)
            self.assertIn("Expected producer b:", explanation)
            self.assertIn("c__gwflow_prepare", explanation)
        finally:
            release.touch()
        self.finish()
        self.assertEqual((self.work / "retained data/c/result.txt").read_text(), "datadata")

    def test_invalid_retained_dependencies_fail_before_initialization(self):
        workflow = self.work / "workflow.py"
        original = workflow.read_text()
        variants = {
            "unknown public output": original.replace("a.outputs['value']", "a.outputs['private.txt']"),
            "foreign Workflow": original.replace("a = gwf.task", "a = Workflow().task"),
            "internal output": original.replace("a.outputs['value']", "target.output('private.txt')"),
            "undeclared boundary": original.replace("empty_task(inputs=[a.outputs['value'], b.outputs['value']])", "empty_task(inputs=[b.outputs['value']])"),
            "undeclared target input": original.replace("inputs=consumer.inputs", "inputs=[b.outputs['value']]"),
            "Task cycle": original.replace("consumer = empty_task(", "cyclic = type(a.outputs['value'])(gwf, 'c', 'combined')\nconsumer = empty_task(").replace("a.outputs['value'], b.outputs['value']", "cyclic, b.outputs['value']").replace("a=a.outputs['value']", "a=cyclic"),
            "Task name": original.replace("alias='c'", "alias='invalid-name'"),
            "results layout": original.replace("alias='c'", "alias='c', result_dir='first producer/nested'"),
            "target membership": original + "\nfrom gwf import Target\ngwf.targets['outside'] = Target('outside', [], ['out'], {})\n",
        }
        for label, declaration in variants.items():
            with self.subTest(label=label):
                workflow.write_text(declaration)
                for selectors in ((), ("a",)):
                    self.cli("run", *selectors, success=False)
                    self.cli("run", "--dry-run", *selectors, success=False)
                self.assertFalse((self.work / ".gwf/gwflow").exists())

    def test_removed_active_consumer_blocks_selected_producer_replacement(self):
        held, release = (self.work / name for name in ("consumer-held", "consumer-release"))
        workflow = self.work / "workflow.py"
        wait = f"touch {shlex.quote(str(held))}; while [ ! -e {shlex.quote(str(release))} ]; do sleep 0.025; done; "
        workflow.write_text(workflow.read_text().replace("echo consumer", wait + "echo consumer"))
        self.cli("run")
        self.wait_for(held.exists)
        try:
            expected = self.cli("run", "--dry-run", "--details")
            self.assertIn("Expected producer a:", expected)
            self.assertIn("Expected producer b:", expected)
            self.configure_workflow(consumer=False)
            self.assertIn("Active consumer c:", self.cli("run", "a", "--force", "--dry-run", "--details", success=False))
        finally:
            release.touch()
        self.finish()
        self.assertNotIn("Active consumer c:", self.cli("run", "a", "--force", "--dry-run", "--details"))

    def wrong_generation_before(self, job):
        self.run_with_fault(job, gate_before_preparation=True)
        self.wait_for(lambda: (self.work / "preparation-held").exists())
        record = record_path(self.work, "a", "operations/*/completion.json")
        saved = read_record(record)
        wrong = {**saved}
        wrong["attempt"] = "0" * 32
        write_record(record, wrong)
        (self.work / "preparation-release").touch()
        self.settle()
        self.assertNotIn("consumer", (self.work / "trace").read_text().splitlines())
        self.assertEqual((self.work / "retained data/first producer/nested/public.txt").read_text(), "data")
        self.assertIn("Expected producer a", self.cli("logs", "c__" + job, "--stderr", "--no-pager"))
        write_record(record, saved)
        self.cli("run")
        self.settle()
        self.assertEqual((self.work / "retained data/c/result.txt").read_text(), "datadata")
        self.assertEqual(Counter((self.work / "trace").read_text().splitlines()), {"producer": 2, "consumer": 1})

    def test_wrong_generation_completion_cannot_supply_preparation(self):
        self.wrong_generation_before("gwflow_prepare")

    def test_computation_rechecks_producer_completion_after_preparation(self):
        self.wrong_generation_before("combine")

    def test_consumer_finishing_still_protects_bound_producers(self):
        self.run_with_fault("gwflow_complete", gate_after_manifest=True)
        self.wait_for(lambda: (self.work / "manifest-held").exists())
        try:
            self.assertIn("consumer", (self.work / "trace").read_text().splitlines())
            self.assertFalse((self.work / "retained data/c").exists())
            explanation = self.cli("run", "a", "--force", "--dry-run", "--details", success=False)
            self.assertIn("Active consumer c:", explanation)
            self.assertIn("c__gwflow_complete", explanation)
        finally:
            (self.work / "manifest-release").touch()
        self.finish()
        self.assertNotIn("Active consumer c:", self.cli("run", "a", "--force", "--dry-run", "--details"))
