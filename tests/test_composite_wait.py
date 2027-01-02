"""Observe pinned composite and child attempts through the installed CLI."""

import json
import os
import shutil

from gwf.backends.local import Client, get_socket_path

import test_managed_recovery
import test_wait
from terminal_session import rendered_lines
from support import FIXTURES, LocalBackendTestCase


class CompositeWaitTests(LocalBackendTestCase):
    inject = test_wait.WaitTests.inject
    start_wait = test_wait.WaitTests.start_wait
    stop_wait = test_wait.WaitTests.stop_wait
    wait_messages = test_wait.WaitTests.wait_messages

    def configure_workflow(self):
        shutil.copy(FIXTURES / "composites.py", self.work / "library.py")
        self.summary = self.work / "results/Pair/Join/summary.txt"
        self.workflow = self.work / "workflow.py"
        self.workflow.write_text("""
import os
from pathlib import Path
from shlex import quote

from gwflow import Workflow
from library import Left, Pair

gwf = Workflow()
common = gwf.task(Left("input.txt"), alias="Common")
source = common.outputs["text"]
definition = Pair(source)
if Path("audit").exists():
    hold = quote(str(Path("hold").resolve()))
    gate = f"while test -e {hold}; do sleep .05; done; "
    revision = os.getenv("GWFLOW_TEST_AUDIT_COMMAND", "")
    definition.task(Left(source, trace=gate + revision), alias="Audit")
if Path("broken").exists():
    definition.task(Left(source, trace="exit 9; "), alias="Broken")
pair = gwf.task(definition)
gwf.task(Left(pair.outputs["report"]), alias="Outside")
""")

    def submissions(self):
        with Client.connect(get_socket_path(self.work)) as client:
            return set(client.status())

    def wait_result(self, *args, code=0, backend="local", env=None):
        before = self.submissions()
        result = self.cli_result("-b", backend, "wait", *args, success=code == 0, env=env)
        self.assertEqual(result.returncode, code, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual(self.submissions(), before)
        return result.stderr

    def test_live_wait_counts_child_targets_once_without_the_external_producer(self):
        self.run_complete("Pair")
        result = self.terminal_cli("wait", "Pair", "Pair/Inner", merge_stderr=True, width=160)
        display = rendered_lines(result.stdout)
        self.assertRegex(display, r"Pair\s+✓ reusable\s+3/3 \[❯+\]")
        self.assertRegex(display, r"Pair/Inner\s+✓ reusable\s+1/1 \[❯+\]")
        self.assertRegex(display, r"Common\s+✓ reusable\s+1/1 \[❯+\]")

    def test_completed_pair_and_nested_scope_exclude_unsubmitted_outside(self):
        self.run_complete("Pair")
        inner = {"Common", "Pair/Inner/Left.v1__A__B", "Pair/Inner"}
        children = inner | {"Pair/Right", "Pair/Join"}
        for selectors, expected in (
            (("Pair",), children | {"Pair"}),
            (("Pair/Inner",), inner),
            (("Pair/*", "Pair/Inner"), children),
        ):
            with self.subTest(selectors=selectors):
                messages = self.wait_result(*selectors)
                self.assertCountEqual([line for line in messages.splitlines() if ":" in line],
                                      [name + ": reusable" for name in expected])
        self.assertIn("Outside: pending", self.wait_result(code=1))
        invalid = self.wait_result("Pair", "Join", "pair/*", code=2)
        for selector in ("Join", "pair/*"):
            self.assertIn(repr(selector), invalid)
        self.assertFalse((self.work / "results/Outside").exists())

    def hold_audit(self):
        (self.work / "audit").touch()
        hold = self.work / "hold"
        hold.touch()
        self.addCleanup(hold.unlink, missing_ok=True)
        self.cli("run", "Pair")
        self.wait_for(self.summary.exists)
        return hold

    def start_pair_wait(self, selector="Pair", *, until="Pair/Audit: running", backend="local", env=None):
        process = self.start_wait("-b", backend, "wait", selector, "--interval", "0.1", env=env)
        self.wait_for(lambda: until in self.wait_messages() or process.poll() is not None)
        self.assertIn(until, self.wait_messages())
        self.assertIsNone(process.poll(), self.wait_messages())
        return process

    def assert_wait_exit(self, process, code):
        self.assertEqual(process.wait(timeout=20), code, self.wait_messages())
        self.assertEqual((self.work / "wait.stdout").read_text(), "")

    def test_join_finishes_while_pair_waits_for_audit_and_ignores_new_matches(self):
        hold = self.hold_audit()
        before = self.submissions()
        process = self.start_pair_wait("Pair*")
        join = self.wait_result("Pair/Join", "--interval", "0.1", "--timeout", "10")
        self.assertIn("Pair/Inner: reusable", join)
        self.assertIn("Pair/Join: reusable", join)
        self.assertNotIn("Pair/Audit:", join)
        self.assertNotIn("Pair:", join)
        self.assertIsNone(process.poll(), self.wait_messages())
        with self.workflow.open("a") as stream:
            stream.write('gwf.task(Left("input.txt"), alias="PairExtra")\n')
        hold.unlink()
        self.assert_wait_exit(process, 0)
        self.assertIn("Pair: reusable", self.wait_messages())
        self.assertNotIn("PairExtra:", self.wait_messages())
        self.assertEqual(self.submissions(), before)

    def test_wait_reports_the_replaced_child_even_when_its_definition_differs(self):
        (self.work / "audit").touch()
        self.run_complete("Pair")
        before = self.submissions()
        original = self.task_attempts()
        env = self.inject(queued_prefix="Pair__gwflow_complete")
        process = self.start_pair_wait(until="Pair: queued", backend="recovery_fixture", env=env)
        # Only the replacing invocation sees this command edit.
        output = self.cli("run", "Pair/Audit", env={**os.environ, "GWFLOW_TEST_AUDIT_COMMAND": "true; "})
        self.assertIn("Submitted 3 jobs across 1 Task", output)
        self.assert_wait_exit(process, 1)
        self.assertIn("attempt replaced: Pair/Audit", self.wait_messages())
        self.finish()
        self.assertNotEqual(self.task_attempts()["Pair/Audit"], original["Pair/Audit"])
        self.assertEqual(len(self.submissions() - before), 3)

    def run_with_fault(self, task, job, **options):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps(options))
        self.cli("-b", "recovery_fixture", "run", task, env=self.inject(job_fault=job))
        self.settle()

    def failed_right_submission(self):
        job = "child_4_Pair_5_Right__write"
        self.run_with_fault("Pair/Right", job, crash_before_execution=True)
        row, = json.loads(self.cli_result("status", "--json", "--details", "Pair/Right").stdout)["tasks"]
        return next(item["submission_name"] for item in row["jobs"] if item["name"] == job)

    def retry_right_in_pair(self):
        previous = self.failed_right_submission()
        self.cli("run", "Pair")
        self.settle()
        return previous

    def test_failed_child_ends_wait_without_canceling_running_sibling(self):
        previous = self.failed_right_submission()
        (self.work / "broken").touch()
        hold = self.hold_audit()
        env = self.inject(submission_states={previous: "UNKNOWN"})
        messages = self.wait_result("Pair", "--interval", "0.1", "--timeout", "10",
                                    code=1, backend="recovery_fixture", env=env)
        self.assertIn(previous, messages)
        self.assertRegex(messages, r"Pair/Broken: .*Jobs failed or canceled: write")
        self.assertIn("Pair/Audit: running", messages)
        self.assertIn("may still be queued or running", messages)
        hold.unlink()
        self.settle()
        self.assertEqual((self.work / "results/Pair/Audit/value.txt").read_text(), "hello\n")
        self.assertFalse((self.work / "results/Pair/Broken").exists())

    def test_removed_child_ends_wait_without_canceling_that_child(self):
        hold = self.hold_audit()
        before = self.submissions()
        process = self.start_pair_wait()
        (self.work / "audit").unlink()
        self.assert_wait_exit(process, 1)
        self.assertIn("Awaited Tasks removed: Pair/Audit", self.wait_messages())
        self.assertEqual(self.submissions(), before)
        hold.unlink()
        self.finish()
        self.assertEqual((self.work / "results/Pair/Audit/value.txt").read_text(), "hello\n")

    def test_new_child_invalidates_pair_without_becoming_an_awaited_attempt(self):
        hold = self.hold_audit()
        before = self.submissions()
        process = self.start_pair_wait("Pair*")
        (self.work / "broken").touch()
        self.assert_wait_exit(process, 1)
        self.assertIn("Pair invalidated: changed declared structure: child membership", self.wait_messages())
        self.assertNotIn("Pair/Broken:", self.wait_messages())
        self.assertEqual(self.submissions(), before)
        hold.unlink()
        self.finish()

    def test_input_change_ends_wait_during_uncertainty_about_a_sibling(self):
        hold = self.hold_audit()
        before = self.submissions()
        job = "child_4_Pair_5_Audit__write"
        env = self.inject(fail_status_prefix=job)
        process = self.start_pair_wait(until="Scheduler unavailable", backend="recovery_fixture", env=env)
        self.inject(job_states={job: "UNKNOWN"})
        self.wait_for(lambda: "Scheduler observations recovered" in self.wait_messages())
        self.assertIn("Pair/Audit: blocked", self.wait_messages())
        self.assertIn("unresolved submission", self.wait_messages())
        self.assertIsNone(process.poll(), self.wait_messages())
        (self.work / "extra.txt").write_text("different input\n")
        self.assert_wait_exit(process, 1)
        self.assertIn("Pair/Right invalidated: input metadata changed", self.wait_messages())
        self.assertEqual(self.submissions(), before)
        hold.unlink()
        self.settle()

    def test_pair_needs_successful_compaction_even_after_join_installs_the_report(self):
        self.run_with_fault("Pair", "Pair__gwflow_complete", compaction_fault="after-consolidating")
        before = self.task_attempts()
        messages = self.wait_result("Pair", code=1)
        self.assertIn("Pair/Join: reusable", messages)
        self.assertRegex(messages, r"Pair: .*compaction unfinished")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.task_attempts(), before)

    def test_damage_defers_pair_and_wait_leaves_the_report_missing(self):
        self.run_complete("Pair")
        before = self.task_attempts()
        self.summary.unlink()
        messages = self.wait_result("Pair", code=1)
        self.assertIn("Pair/Join: repairable", messages)
        self.assertIn("Pair: deferred", messages)
        self.assertFalse(self.summary.exists())
        self.assertEqual(self.task_attempts(), before)

    def test_unknown_earlier_child_submission_can_settle_without_a_new_run(self):
        previous = self.retry_right_in_pair()
        before = self.submissions()
        env = self.inject(submission_states={previous: "UNKNOWN"}, record_status=True)
        process = self.start_pair_wait(until=previous, backend="recovery_fixture", env=env)
        observations = self.work / "backend-observations.jsonl"
        self.wait_for(lambda: observations.read_text().count(previous) >= 2 or process.poll() is not None)
        self.assertIsNone(process.poll(), self.wait_messages())
        self.inject()
        self.assert_wait_exit(process, 0)
        self.assertEqual(self.submissions(), before)

    def test_conflicting_ids_on_earlier_child_submission_fail_without_polling(self):
        previous = self.retry_right_in_pair()
        env = self.inject(conflicting_tracking_prefix=previous.rsplit("__", 1)[0])
        messages = self.wait_result("Pair", "--interval", "0.1", "--timeout", "6",
                                    code=1, backend="recovery_fixture", env=env)
        self.assertIn("Conflicting saved and tracked job IDs for Pair/Right", messages)
        self.assertIn(previous, messages)

    def test_damaged_child_needs_repair_once_earlier_submission_stops_running(self):
        previous = self.retry_right_in_pair()
        before = self.submissions()
        result = self.work / "results/Pair/Right/value.txt"
        result.unlink()
        env = self.inject(submission_states={previous: "RUNNING"})
        process = self.start_pair_wait("Pair/Right", until=previous, backend="recovery_fixture", env=env)
        self.inject()
        self.assert_wait_exit(process, 1)
        self.assertIn("Pair/Right: repairable", self.wait_messages())
        self.assertFalse(result.exists())
        self.assertEqual(self.submissions(), before)

    def test_unknown_earlier_submission_cannot_hide_a_damaged_child_result(self):
        previous = self.retry_right_in_pair()
        result = self.work / "results/Pair/Right/value.txt"
        result.unlink()
        env = self.inject(submission_states={previous: "UNKNOWN"})
        messages = self.wait_result("Pair/Right", "--interval", "0.1", "--timeout", "6",
                                    code=1, backend="recovery_fixture", env=env)
        self.assertIn("Pair/Right: blocked", messages)
        self.assertIn("value.txt", messages)
        self.assertFalse(result.exists())

    def test_unknown_live_slurm_state_keeps_waiting_for_a_compacted_child(self):
        env = test_managed_recovery.ManagedCoordinationTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", "Pair", env=env)
        self.finish()
        submitted = self.work / "slurm-submitted.jsonl"
        before = submitted.read_text()
        completion = next(job for job in map(json.loads, before.splitlines())
                          if job["name"].startswith("child_4_Pair_5_Right__gwflow_complete__"))
        overrides = self.work / "slurm-observations.json"
        overrides.write_text(json.dumps({"squeue": {
            completion["id"]: {"state": "COMPLETING", "reported_state": ""}}}))
        process = self.start_pair_wait(until=completion["name"], backend="slurm", env=env)
        overrides.unlink()
        self.assert_wait_exit(process, 0)
        self.assertEqual(submitted.read_text(), before)
