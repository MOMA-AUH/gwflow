"""External input preparation through installed workflows and local workers."""

import json
import os
import shutil
import subprocess
import sys
from contextlib import contextmanager

from gwf.backends.local import Client, get_socket_path

from record_fixtures import read_record

from support import TASK_FACTORY, FIXTURES, LocalBackendTestCase
import test_managed
import test_managed_recovery


class ExternalInputTests(LocalBackendTestCase):
    settle = test_managed.ManagedCliTests.settle
    inject = test_managed_recovery.ManagedCoordinationTests.inject

    def configure_workflow(self, *, source="input.txt", boundary=None, settings="", command=None):
        if boundary is None:
            boundary = [source]
        if command is None:
            command = "printf '%s\\n' {source} > alias.txt; cat {source} > {out}"
        (self.work / "workflow.py").write_text(
            TASK_FACTORY + "from gwflow import Task, Workflow, shell\n"
            f"gwf = Workflow({settings})\n"
            f"task = empty_task(inputs={boundary!r})\n"
            f"target = task.target('read', inputs={[source]!r}, outputs=['out.txt', 'alias.txt'])\n"
            f"target << shell({command!r}, source={source!r}, out=target.output('out.txt'))\n"
            "task.retain('result', source=target.output('out.txt'), path='result.txt')\n"
            "task.retain('alias', source=target.output('alias.txt'), path='alias.txt')\n"
            "gwf.task(task, alias='sample')\n"
        )

    def test_external_alias_is_absolute_read_in_place_and_reusable(self):
        alias = self.work / "input's $alias.txt"
        alias.symlink_to("input.txt")
        self.configure_workflow(source=alias.name)
        before = (self.work / "input.txt").read_bytes()
        for command in (("run", "--dry-run",), ("status", "*",), ("run", "--dry-run")):
            self.cli(*command)
        self.assertFalse((self.work / ".gwf/gwflow").exists())
        self.run_complete()
        result = self.work / "results/sample"
        self.assertEqual((result / "result.txt").read_bytes(), before)
        self.assertEqual((result / "alias.txt").read_text(), str(alias) + "\n")
        self.assertEqual((self.work / "input.txt").read_bytes(), before)
        self.assertFalse(any(path.is_symlink() for path in (self.work / "work").rglob("*")))
        self.assertNoSubmissions(self.cli("run"))

    def test_input_permission_change_does_not_change_metadata_baseline(self):
        self.run_complete()
        source = self.work / "input.txt"
        source.chmod(0)
        try:
            self.assertRegex(self.cli("run", "--dry-run"), r"Task sample\s+Reuse\s+")
            self.assertNoSubmissions(self.cli("run"))
        finally:
            source.chmod(0o600)

    def fault(self, job="gwflow_prepare", **options):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps(options))
        return self.inject(job_fault="sample__" + job)

    def test_submission_returns_before_preparation_and_observes_later_input(self):
        env = self.fault(gate_before_preparation=True)
        self.cli("-b", "recovery_fixture", "run", env=env)
        self.wait_for(lambda: (self.work / "preparation-held").exists())
        try:
            self.assertFalse((self.work / "results/sample").exists())
            (self.work / "input.txt").write_text("changed before preparation\n")
        finally:
            (self.work / "preparation-release").touch()
        self.finish()
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "changed before preparation\n")
        self.assertIn("Reuse", self.cli("run", "--dry-run"))

    @contextmanager
    def input_before_installation(self):
        env = self.fault(job="gwflow_complete", gate_after_manifest=True)
        self.cli("-b", "recovery_fixture", "run", env=env)
        self.wait_for(lambda: (self.work / "manifest-held").exists())
        try:
            yield self.work / "input.txt"
        finally:
            (self.work / "manifest-release").touch()
        self.settle()
        self.assertFalse((self.work / "results/sample").exists())

    def test_missing_input_before_installation_blocks_completion(self):
        with self.input_before_installation() as source:
            source.unlink()
        log = self.cli("logs", "sample__gwflow_complete", "--stderr", "--no-pager")
        self.assertIn("External inputs unavailable after preparation", log)
        self.assertIn(f"Cannot observe external input {source}", log)
        self.assertIn("[Errno 2]", log)
        self.assertNotIn("fresh attempt", log)
        self.assertIn("gwflow run --dry-run", log)
        row, = json.loads(self.cli_result("status", "--json").stdout)["tasks"]
        self.assertEqual((row["next_action"], row["reason"]["code"]), ("blocked", "input_unavailable"))

    def test_changed_input_immediately_before_installation_prevents_completion(self):
        with self.input_before_installation() as source:
            source.write_text("changed after computation\n")
        self.assertIn("fresh attempt", self.cli("run", "--dry-run"))
        log = self.cli("logs", "sample__gwflow_complete", "--stderr", "--no-pager")
        self.assertIn("changed after preparation", log)
        self.assertIn("a fresh attempt is required", log)
        row, = json.loads(self.cli_result("status", "--json").stdout)["tasks"]
        self.assertEqual((row["next_action"], row["reason"]["code"]), ("run", "inputs_changed"))

    def test_interrupted_baseline_publication_can_restart_same_attempt(self):
        env = self.fault(crash_before_baseline=True)
        self.cli("-b", "recovery_fixture", "run", env=env)
        self.settle()
        before = self.cli("run", "--dry-run", "--details")
        attempt_line = next(line for line in before.splitlines() if "Attempt:" in line)
        (self.work / "input.txt").write_text("baseline was not committed\n")
        self.assertIn("preparation", self.cli("run", "--dry-run"))
        self.cli("run")
        self.settle()
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "baseline was not committed\n")
        self.assertIn(attempt_line, self.cli("run", "--dry-run", "--details"))
        self.assertIn("Reuse", self.cli("run", "--dry-run"))

    def test_retry_never_replaces_a_committed_baseline(self):
        env = self.fault(crash_after_baseline=True)
        self.cli("-b", "recovery_fixture", "run", env=env)
        self.settle()
        evidence = {path: path.read_bytes() for path in (self.work / ".gwf/gwflow").rglob("*.json")}
        source = self.work / "input.txt"
        original, info = source.read_bytes(), source.stat()
        source.write_text("different input\n")
        self.assertIn("fresh attempt", self.cli("run", "--dry-run"))
        self.assertEqual({path: path.read_bytes() for path in evidence}, evidence)
        source.write_bytes(original)
        os.utime(source, ns=(info.st_atime_ns, info.st_mtime_ns))
        self.cli("run")
        self.settle()
        self.assertEqual((self.work / "results/sample/result.txt").read_bytes(), original)
        self.assertIn("Reuse", self.cli("run", "--dry-run"))
        # Fault injection intentionally locates a record by kind; user behavior
        # above establishes its meaning, this check enforces immutability.
        baselines = [path for path, content in evidence.items() if json.loads(content).get("kind") == "gwflow.inputs"]
        self.assertEqual(len(baselines), 1)
        self.assertEqual(read_record(baselines[0]), json.loads(evidence[baselines[0]]))

    def test_size_and_backward_mtime_changes_are_detected_without_preview_writes(self):
        self.run_complete()
        source = self.work / "input.txt"
        original, info = source.read_bytes(), source.stat()
        evidence = {path: path.read_bytes() for path in (self.work / ".gwf/gwflow").rglob("*.json")}
        for content, mtime in ((b"longer input\n", info.st_mtime_ns), (original, info.st_mtime_ns - 1_000_000_000)):
            with self.subTest(content=content, mtime=mtime):
                source.write_bytes(content)
                os.utime(source, ns=(info.st_atime_ns, mtime))
                self.assertRegex(self.cli("status", "*"), r"(?m)^sample\s+pending\s+0/3\s+fresh attempt required")
                for command in (("run", "--dry-run",), ("status", "--details")):
                    self.assertIn("fresh attempt", self.cli(*command))
                self.assertIn("fresh attempt", self.cli("run", "--dry-run"))
                self.assertEqual({path: path.read_bytes() for path in evidence}, evidence)
        # Deliberately document the accepted metadata-only detection limit.
        source.write_bytes(b"other\n")
        os.utime(source, ns=(info.st_atime_ns, info.st_mtime_ns))
        self.assertIn("Reuse", self.cli("run", "--dry-run"))
        self.assertEqual((self.work / "results/sample/result.txt").read_bytes(), original)

    def test_equal_metadata_symlink_retarget_after_preparation_blocks_computation(self):
        source = self.work / "input.txt"
        other = self.work / "other.txt"
        other.write_bytes(b"other\n")
        os.utime(other, ns=(source.stat().st_atime_ns, source.stat().st_mtime_ns))
        alias = self.work / "alias.txt"
        alias.symlink_to(source)
        self.configure_workflow(source=alias.name)
        self.cli("-b", "recovery_fixture", "run", env=self.fault(gate_after_baseline=True))
        self.wait_for(lambda: (self.work / "baseline-held").exists())
        try:
            alias.unlink()
            alias.symlink_to(other)
        finally:
            (self.work / "baseline-release").touch()
        self.settle()
        self.assertFalse((self.work / "results/sample").exists())
        self.assertFalse(list((self.work / "work").rglob("out.txt")))
        self.assertIn("fresh attempt", self.cli("run", "--dry-run"))
        self.cli("run")
        self.settle()
        self.assertEqual((self.work / "results/sample/result.txt").read_bytes(), b"other\n")

    def test_invalid_external_inputs_and_undeclared_bindings_fail_before_submission(self):
        (self.work / "directory").mkdir()
        os.mkfifo(self.work / "pipe")
        (self.work / "broken").symlink_to("missing")
        for source in ("missing", "directory", "pipe", "broken"):
            with self.subTest(source=source):
                self.configure_workflow(source=source)
                self.cli("run", success=False)
                self.assertFalse((self.work / ".gwf/gwflow").exists())
        self.configure_workflow(boundary=[])
        self.assertIn("boundary input", self.cli("run", success=False))
        self.configure_workflow()
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("source='input.txt'", "source='extra.txt'"))
        self.assertIn("declared target input", self.cli("run", success=False))

    def test_managed_storage_cannot_be_passed_as_external_input(self):
        for root in ("work", "results", ".gwf", "transfer"):
            directory = self.work / root
            directory.mkdir(exist_ok=True)
            source = directory / "managed.txt"
            source.write_text("untouched")
            alias = self.work / "external-alias"
            alias.symlink_to(source)
            try:
                for path in (str(source), alias.name):
                    self.configure_workflow(source=path, settings="results_staging_root='transfer'")
                    self.assertIn("managed storage", self.cli("run", success=False))
                    self.assertEqual(source.read_text(), "untouched")
            finally:
                alias.unlink()

    def test_preparation_resources_overlay_workflow_defaults(self):
        self.stop_worker(self.worker)
        self.workers = 3
        self.worker = self.start_worker()
        self.configure_workflow(settings="defaults={'cores':3, 'memory':'8g'}, preparation_defaults={'cores':1, 'memory':None}")
        self.cli("-b", "recovery_fixture", "run", env=self.inject(capture_options=True))
        self.finish()
        options = [json.loads(line) for line in (self.work / "submitted-options.jsonl").read_text().splitlines()]
        preparation = next(item["options"] for item in options if item["name"].startswith("sample__gwflow_prepare__"))
        compute = next(item["options"] for item in options if item["name"].startswith("sample__read__"))
        self.assertEqual(preparation, {"cores":1})
        self.assertEqual(compute, {"cores":3, "memory":"8g"})

    def test_disappeared_input_requires_fresh_attempt_without_changing_completion(self):
        self.run_complete()
        (self.work / "input.txt").unlink()
        self.assertIn("external input unavailable", self.cli("run", "--dry-run", success=False))
        self.assertIn("fresh attempt", self.cli("run", success=False))
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "hello\n")

    def test_missing_input_blocks_resuming_initialization_and_preserves_cleaned_results(self):
        self.run_complete()
        previous = self.task_attempts()["sample"]
        self.cli("clean", "sample", "--delete")
        results = self.work / "results/sample"
        retained = {path.name: path.read_bytes() for path in results.iterdir()}
        interrupted = subprocess.run([sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work),
                                      "before_removal", "sample", "run", "--force", "sample"],
                                     cwd=self.work, capture_output=True, text=True, timeout=30)
        self.assertEqual(interrupted.returncode, 92, interrupted.stdout + interrupted.stderr)
        selected = self.task_attempts()["sample"]
        self.assertNotEqual(selected, previous)
        source = self.work / "input.txt"
        source.unlink()
        with Client.connect(get_socket_path(self.work)) as client:
            jobs = client.status()
            for options in (("--dry-run", "--details"), ()):
                output = self.cli("run", *options, success=False)
                self.assertIn(str(source), output)
                self.assertNotIn("remove previous", output.lower())
                self.assertNotIn("Would submit", output)
                self.assertNoSubmissions(output)
                self.assertEqual(client.status(), jobs)
                self.assertEqual({path.name: path.read_bytes() for path in results.iterdir()}, retained)
        source.write_text("restored\n")
        self.run_complete()
        self.assertEqual(self.task_attempts()["sample"], selected)
        self.assertEqual((results / "result.txt").read_bytes(), b"restored\n")
        self.assertIn("Reuse", self.cli("run", "--dry-run"))

    def test_symlink_parent_components_preserve_the_declared_file(self):
        (self.work / "actual/nested").mkdir(parents=True)
        (self.work / "actual/input.txt").write_text("intended input\n")
        (self.work / "link").symlink_to("actual/nested")
        for source in ("link/../input.txt", str(self.work / "link/../input.txt")):
            with self.subTest(source=source):
                self.configure_workflow(source=source)
                self.run_complete()
                self.assertEqual((self.work / "results/sample/result.txt").read_text(), "intended input\n")
                self.assertEqual((self.work / "results/sample/alias.txt").read_text(), str(self.work / "link/../input.txt") + "\n")

    def test_preparation_retry_does_not_reuse_previous_admission_acknowledgement(self):
        self.cli("-b", "recovery_fixture", "run", env=self.fault(crash_before_baseline=True))
        self.settle()
        env = self.fault(gate_before_preparation=True)
        self.inject(job_fault="sample__gwflow_prepare", lose_tracking="sample__gwflow_prepare")
        self.cli("-b", "recovery_fixture", "run", env=env, success=False)
        self.wait_for(lambda: (self.work / "preparation-held").exists())
        try:
            self.assertIn("submission outcome unknown", self.cli("run", "--dry-run", success=False))
            self.assertIn("unresolved submission", self.cli("run", success=False))
        finally:
            (self.work / "preparation-release").touch()
        self.settle()
