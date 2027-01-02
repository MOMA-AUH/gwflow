"""Scoped managed reads through installed CLI and real filesystem faults."""

import ctypes
import errno
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from gwflow.storage import owned_files
from record_fixtures import read_record, record_path, restore_individual, write_record
from support import FIXTURES, TASK_FACTORY, LocalBackendTestCase
import test_managed_recovery
import test_planning_io
import test_transfer


class DirectoryLookupTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "managed directory"
        self.path.mkdir()

    def test_native_openat2_outside_submission_or_walk_if_unavailable(self):
        syscall = owned_files._syscall
        results = []

        def observed(*args):
            fd = syscall(*args)
            if fd < 0:
                self.assertIn(ctypes.get_errno(), (errno.ENOSYS, errno.EPERM))
            results.append(fd)
            return fd

        with (patch.object(owned_files, "_syscall", observed if syscall is not None else None),
              patch("os.open", wraps=os.open) as walk, owned_files.directory(self.path) as opened):
            self.assertTrue(os.path.samestat(os.fstat(opened), self.path.stat()))
            if syscall is None or results == [-1]:
                self.assertEqual([call.args[0] for call in walk.call_args_list], list(self.path.parts))
            else:
                self.assertEqual(results, [opened])
                walk.assert_not_called()

    def test_interrupted_openat2_falls_back_after_one_call(self):
        def interrupted(*args):
            ctypes.set_errno(errno.EINTR)
            return -1

        with (patch.object(owned_files, "_syscall", side_effect=interrupted) as lookup,
              patch("os.open", wraps=os.open) as walk, owned_files.directory(self.path) as opened):
            self.assertTrue(os.path.samestat(os.fstat(opened), self.path.stat()))
        lookup.assert_called_once()
        self.assertEqual([call.args[0] for call in walk.call_args_list], list(self.path.parts))


class DirectoryObservationTests(LocalBackendTestCase):
    configure_workflow = test_planning_io.ProducerEvidenceTests.configure_workflow
    probe = test_planning_io.PlanningObservationTests.probe
    scenario = test_planning_io.PlanningObservationTests.scenario

    def test_prefix_opens_do_not_multiply_with_records_or_path_depth(self):
        root = self.work
        for consumers, references, depth in ((1, 1, 0), (1, 3, 0), (4, 1, 0), (1, 1, 12), (1, 3, 12)):
            with self.subTest(consumers=consumers, references=references, depth=depth):
                self.work = root / f"case-{consumers}-{references}-{depth}"
                for _ in range(depth):
                    self.work /= "level"
                self.work.mkdir(parents=True)
                (self.work / "input.txt").write_text("reference\n")
                self.configure()
                self.configure_workflow(consumers, references)
                self.evidence_label += f"depth-{depth}-"
                self.start_worker()
                self.run_complete()
                output, report = self.probe("status")
                self.assertEqual(output, self.cli_result("status").stdout)
                self.assertLessEqual(report["paths"]["planning"].get("directory_opens:/", 0), 8)
                self.assertLessEqual(report["counts"]["planning"]["directory_opens"],
                                     100 + 6 * depth + 30 * consumers)
                self.assertLessEqual(report["peak_opened_descriptors"], 66)

    def test_copied_bookkeeping_root_cannot_replace_persistent_attempt_locks(self):
        self.run_complete()
        root = self.work / ".gwf/gwflow"
        replacement = self.work / "replacement"
        saved = self.work / "displaced"
        shutil.copytree(root, replacement)
        before, after = self.scenario(
            [["status", "--details"], ["status", "--details"]],
            [{"pass": 0, "after": str(root / "owner.json"),
              "rename": {str(root): str(saved), str(replacement): str(root)}}],
        )
        self.assertNotEqual(before["exit_code"], 0, before["output"])
        self.assertIn("Managed directory changed", before["output"])
        self.assertNotEqual(after["exit_code"], 0, after["output"])
        self.assertIn("ownership or lock identity changed", after["output"])
        self.assertEqual((self.work / "results/sample0/copy.txt").read_text(), "hello\n")
        for result in (before, after):
            self.assertEqual(result["directories_before"], result["directories_after"])

    def test_symlink_substitution_of_opened_directory_never_reads_outside_evidence(self):
        self.run_complete()
        root = self.work / ".gwf/gwflow"
        outside = self.work / "outside"
        shutil.copytree(root, outside)
        sentinel = outside / "sentinel"
        sentinel.write_text("outside data")
        snapshot = {str(p.relative_to(outside)): p.read_bytes() for p in outside.rglob("*") if p.is_file()}
        result, = self.scenario(
            [["status", "--details"]],
            [{"pass": 0, "after": str(root / "owner.json"),
              "rename": {str(root): str(self.work / "displaced")}, "symlink": {str(root): str(outside)}}],
        )
        self.assertNotEqual(result["exit_code"], 0, result["output"])
        self.assertIn("Managed directory changed", result["output"])
        self.assertEqual(snapshot, {str(p.relative_to(outside)): p.read_bytes() for p in outside.rglob("*") if p.is_file()})
        self.assertEqual(result["directories_before"], result["directories_after"])

    def test_resources_close_after_repeated_success_failure_and_interruption(self):
        self.run_complete()
        owner = str(self.work / ".gwf/gwflow/owner.json")
        for failure in (None, "error", "interrupt"):
            with self.subTest(failure=failure):
                actions = [] if failure is None else [{"pass": 0, "after": owner, failure: True}]
                results = self.scenario([["status"], ["run", "--dry-run"], ["run", "--dry-run"], ["run"]], actions)
                for index, result in enumerate(results):
                    self.assertEqual(result["directories_before"], result["directories_after"])
                    if index or failure is None:
                        self.assertEqual(result["exit_code"], 0, result["output"])
                        self.assertRegex(result["output"], "reusable|Reuse")
                    else:
                        self.assertNotEqual(result["exit_code"], 0)

    def test_very_deep_paths_use_bounded_descriptors(self):
        self.work = self.work.joinpath(*(["deep"] * 72))
        self.work.mkdir(parents=True)
        (self.work / "input.txt").write_text("hello\n")
        self.configure()
        self.configure_workflow()
        self.start_worker()
        self.run_complete()
        for command in (("status",), ("run", "--dry-run"), ("run",)):
            with self.subTest(command=command):
                output, report = self.probe(*command)
                self.assertEqual(output, self.cli_result(*command).stdout)
                self.assertLessEqual(report["peak_opened_descriptors"], 67)


class DirectoryRecoveryTests(LocalBackendTestCase):
    configure_workflow = test_transfer.TransferRecoveryTests.configure_workflow
    fault = test_transfer.TransferRecoveryTests.fault
    inject = test_transfer.TransferRecoveryTests.inject
    settle = test_transfer.TransferRecoveryTests.settle
    probe = test_planning_io.PlanningObservationTests.probe

    def test_deep_retained_directory_scans_bound_descriptors_during_recovery(self):
        workflow = self.work / "workflow.py"
        nested = "nested/" * 72 + "two.txt"
        workflow.write_text(workflow.read_text().replace("path='nested/two.txt'", f"path={nested!r}"))
        self.cli("-b", "recovery_fixture", "run", env=self.fault(crash_after_results_install=True))
        self.settle()
        for command in (("status",), ("run", "--dry-run")):
            with self.subTest(command=command):
                output, report = self.probe(*command)
                self.assertEqual(output, self.cli_result(*command).stdout)
                self.assertLessEqual(report["peak_opened_descriptors"], 67)
        self.cli("run")
        self.settle()
        self.assertRegex(self.cli("run", "--dry-run"), r"Task a\s+Reuse")
        self.assertEqual((self.work / "results/samples/a/report" / nested).read_text(), "second")
        self.assertEqual((self.work / "trace").read_text().splitlines(), ["compute"])


class SubmissionFixture(LocalBackendTestCase):
    probe = test_planning_io.PlanningObservationTests.probe
    depth = 0
    tasks = 1
    openat2_platform = (sys.platform == "linux" and sys.maxsize >= 2**32
                        and os.uname().machine in ("aarch64", "x86_64"))

    def measure_command(self, *command, instrument):
        if not instrument:
            start = time.perf_counter()
            output = self.cli_result(*command).stdout
            return output, {"seconds": time.perf_counter() - start}
        output, report = self.probe(*command)
        counts = {key: sum(phase.get(key, 0) for phase in report["counts"].values())
                  for key in ("directory_opens", "directory_checks", "directory_fstats",
                              "ancestry_stats", "openat2_success", "openat2_unavailable")}
        counts["peak_descriptors"] = report["peak_opened_descriptors"]
        counts["path_depth"] = report["path_depth"]
        return output, counts

    def make_workdir(self):
        path = super().make_workdir().joinpath(*(["d"] * self.depth))
        path.mkdir(parents=True, exist_ok=True)
        return path

    def configure_workflow(self):
        self.write_workflow(f"test -e {shlex.quote(str(self.work / 'retry'))} && printf done > value")

    def write_workflow(self, command):
        (self.work / "workflow.py").write_text(
            TASK_FACTORY + "from gwflow import Workflow\ngwf = Workflow()\n"
            "task = empty_task(inputs=[])\n"
            "target = task.target('compute', inputs=[], outputs=['value'])\n"
            f"target << {command!r}\n"
            "task.retain('value', source=target.output('value'), path='value')\n"
            f"for index in range({self.tasks}):\n"
            "    gwf.task(task, alias=f'task{index}')\n"
        )

    def assert_reusable_results(self):
        for index in range(self.tasks):
            self.assertEqual((self.work / f"results/task{index}/value").read_text(), "done")
        reuse = self.cli("run")
        self.assertNoSubmissions(reuse)
        self.assertEqual(reuse.count("Reuse"), self.tasks)


class SubmissionDirectoryTests(SubmissionFixture):
    def measure(self, *, instrument):
        def submit(jobs):
            output, counts = self.measure_command("run", "--details", instrument=instrument)
            self.assertIn(f"Submitted {jobs * self.tasks} jobs across {self.tasks} Task", output)
            self.settle()
            return counts

        fresh = submit(3)
        attempts = self.task_attempts()
        self.assertEqual(len(attempts), self.tasks)
        (self.work / "retry").touch()
        retry = submit(2)
        self.assertEqual(self.task_attempts(), attempts)
        self.assert_reusable_results()
        return {"fresh": fresh, "retry": retry}

    def test_submission_traversal_is_bounded(self):
        for phase, counts in self.measure(instrument=True).items():
            with self.subTest(phase=phase):
                self.assertGreater(counts["directory_checks"], 0)
                self.assertGreater(counts["peak_descriptors"], 0)
                self.assertLessEqual(counts["peak_descriptors"], 67)
                # Bootstrap and creation still walk components. Retry also
                # inspects every prior job during ordinary planning.
                depth = max(0, counts["path_depth"] - 2)
                if counts["openat2_unavailable"] or not self.openat2_platform:
                    opens = (2100 + 300 * depth) * self.tasks
                else:
                    self.assertGreater(counts["openat2_success"], 0)
                    opens = 120 + 470 * self.tasks + (30 + 8 * self.tasks) * depth
                self.assertLessEqual(counts["directory_opens"], opens)
                checks = 210 + 5 * depth if phase == "fresh" else 1100 + 40 * depth
                self.assertLessEqual(counts["directory_checks"], checks * self.tasks)
                # Count the ancestry subset separately so reductions in
                # unrelated root checks cannot hide repeated record walks.
                ancestry = 120 + 4 * depth if phase == "fresh" else 800 + 40 * depth
                self.assertLessEqual(counts["ancestry_stats"], ancestry * self.tasks)


class DeepSubmissionDirectoryTests(SubmissionDirectoryTests):
    tasks = 4
    depth = 20


@patch.dict(os.environ, GWFLOW_PROBE_FILTER_OPENAT2="1")
class FilteredSubmissionDirectoryTests(SubmissionDirectoryTests):
    def measure(self, *, instrument):
        phases = super().measure(instrument=instrument)
        for counts in phases.values():
            self.assertEqual(counts["openat2_success"], 0)
        return phases


class SubmissionDirectoryFaultTests(SubmissionFixture):
    scenario = test_planning_io.PlanningObservationTests.scenario

    def refuse(self, publication="gwflow_prepare-intent.json", **action):
        result, = self.scenario([["run"]], [{"pass": 0, "after": "published:" + publication, **action}])
        self.assertNotEqual(result["exit_code"], 0, result)
        self.assertNoSubmissions(result["output"])
        self.assertEqual(result["directories_before"], result["directories_after"])

    def test_renamed_ancestor_cannot_authorize_submission_through_a_symlink(self):
        root = self.work / ".gwf/gwflow/owners"
        saved = self.work / "saved"
        self.refuse(rename={str(root): str(saved)}, symlink={str(root): str(saved)})
        self.assertFalse(list(saved.rglob("rejected.json")))
        self.assertFalse(list(saved.rglob(".record-access-*")))

    def test_replacement_during_publication_cannot_receive_writes(self):
        root = self.work / ".gwf/gwflow/owners"
        outside = self.work / "outside"
        outside.mkdir()
        (outside / "sentinel").write_text("outside")
        self.refuse(rename={str(root): str(self.work / "saved"), str(outside): str(root)})
        self.assertEqual(list(root.iterdir()), [root / "sentinel"])
        self.assertEqual((root / "sentinel").read_text(), "outside")

    def test_substituting_a_parent_even_with_the_original_leaf_refuses_admission(self):
        self.refuse(replace_parent=[str(self.work / ".gwf/gwflow/owners")])

    def test_replacing_the_submission_lock_parent_with_the_same_records_refuses_admission(self):
        self.refuse(replace_parent=[str(self.work / ".gwf")], restore=["gwflow"])

    def test_displaced_attempt_cannot_receive_an_intent_after_the_revision_changes(self):
        root = self.work / ".gwf/gwflow/owners"
        saved = self.work / "saved"
        self.refuse("ready:record-state.json", rename={str(root): str(saved)})
        self.assertFalse(list(saved.rglob("intent.json")))

    def test_missing_work_root_stays_missing_after_selection(self):
        work = self.work / "work"
        self.refuse("current.json", rename={str(work): str(self.work / "saved")})
        self.assertFalse(work.exists())

    def test_successful_submission_closes_directories(self):
        (self.work / "retry").touch()
        result, = self.scenario([["run"]], [])
        self.assertEqual(result["exit_code"], 0, result)
        self.assertEqual(result["directories_before"], result["directories_after"])
        self.finish()

    def test_interrupted_publication_closes_directories(self):
        self.refuse(interrupt=True)

    def test_failed_publication_closes_directories(self):
        self.refuse(error=True)


class CommandDirectoryTests(SubmissionFixture):
    tasks = 2
    depth = 20
    filter_error = "EPERM"

    def configure_workflow(self):
        self.write_workflow("printf 'task log' && printf done > value")

    def measure(self, *, instrument):
        measurements = {}

        def observe(*command):
            output, counts = self.measure_command(*command, instrument=instrument)
            measurements[" ".join(command)] = counts
            return output

        self.run_complete()
        selected = observe("clean", "task0")
        self.assertIn("Cleanup preview — 1 eligible", selected)
        self.assertNotIn("Task task1", selected)
        preview = observe("clean")
        self.assertIn(f"Cleanup preview — {self.tasks} eligible", preview)
        history = observe("logs", "task0", "--history")
        self.assertIn("task0__compute", history)
        self.assertNotIn("task1__", history)
        stream = observe("logs", "task0__compute", "--no-pager")
        self.assertIn("task log", stream)
        receipt = observe("clean", "task0", "--delete")
        self.assertIn("Cleanup outcomes — 1 removed", receipt)
        self.assertNotIn("Task task1", receipt)
        self.assertFalse(list((self.work / "work/task0").iterdir()))
        self.assertTrue(list((self.work / "work/task1").iterdir()))
        self.assertEqual(self.cli_result("logs", "task0__compute", "--no-pager").stdout, stream)
        self.assert_reusable_results()
        return measurements

    def test_cleanup_and_log_directory_opens(self):
        for command, counts in self.measure(instrument=True).items():
            with self.subTest(command=command):
                self.assertGreater(counts["peak_descriptors"], 0)
                self.assertLessEqual(counts["peak_descriptors"], 67)
                if self.openat2_platform and not counts["openat2_unavailable"]:
                    self.assertGreater(counts["openat2_success"], 0)
                    # Deletion also revalidates ownership and publishes cleanup progress.
                    depth = max(0, counts["path_depth"] - 2)
                    limit = 500 + 12 * depth if "--delete" in command else 180 + 8 * depth
                    self.assertLessEqual(counts["directory_opens"], limit)

    def test_component_walk_for_cleanup_and_logs(self):
        with patch.dict(os.environ, GWFLOW_PROBE_FILTER_OPENAT2=self.filter_error):
            for command, counts in self.measure(instrument=True).items():
                with self.subTest(command=command, error=self.filter_error):
                    self.assertEqual(counts["openat2_success"], 0)
                    if self.openat2_platform:
                        self.assertGreater(counts["openat2_unavailable"], 0)
                    self.assertLessEqual(counts["peak_descriptors"], 67)


class ShallowCommandDirectoryTests(CommandDirectoryTests):
    depth = 0
    filter_error = "ENOSYS"


class SelectedAttemptTests(SubmissionFixture):
    tasks = 3
    inject = test_managed_recovery.ManagedCoordinationTests.inject

    def configure_workflow(self):
        self.write_workflow("printf done > value")

    def cancellation_environment(self):
        return self.inject(running_prefix="task0", record_cancellations=True, accept_cancel_only=True)

    def assert_only_task0_read(self, report):
        self.assertEqual(test_planning_io.path_operations(report, "read", "/current.json"), 1)
        for phase in report["paths"].values():
            for path in phase:
                if path.startswith(("read:", "file_opens:")) and "/tasks/" in path:
                    self.assertIn("/tasks/task0/", path)

    def test_cancellation_reads_only_matching_tasks_before_sending_requests(self):
        self.run_complete()
        expected = re.findall(r"; submission (\S+)", self.cli("logs", "task0", "--details"))
        self.assertEqual(len(expected), 3)
        with patch.dict(os.environ, self.cancellation_environment()):
            output, report = self.probe("-b", "recovery_fixture", "cancel", "task[0]", "task0")
        self.assertIn("3 cancellation requests accepted", output)
        requests = self.work / "cancellation-requests.jsonl"
        self.assertCountEqual([json.loads(line) for line in requests.read_text().splitlines()], expected)
        self.assert_only_task0_read(report)

    def interrupt_completion(self):
        output = self.cli("-b", "recovery_fixture", "run", "task0", "--force", success=False,
                          env=self.inject(reject_prefix="task0__gwflow_complete"))
        self.assertIn("injected submission failure", output)
        self.settle()

    def test_recovery_reads_only_the_requested_task_to_resolve_its_completion(self):
        self.run_complete()
        self.interrupt_completion()
        output, report = self.probe("recover", "task0")
        self.assertIn("Resolved 1 submission.", output)
        self.assertIn("Resolved submission task0__gwflow_complete__", output)
        self.assertIn("No unresolved submissions", self.cli("recover", "task0"))
        self.assert_only_task0_read(report)

    def test_abandoned_initialization_is_not_a_recorded_task(self):
        self.run_complete("task0")
        result = subprocess.run([sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work),
                                 "before_selection", "task1", "run", "task1"],
                                cwd=self.work, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 90, result.stdout + result.stderr)
        self.assertIn("No admitted work", self.cli("cancel", "task1"))
        self.assertIn("no recorded attempt", self.cli("recover", "task1"))

        (self.work / "workflow.py").write_text("from gwflow import Workflow\ngwf = Workflow()\n")
        output = self.cli("-b", "recovery_fixture", "cancel", "task*", "task1",
                          env=self.cancellation_environment(), success=False)
        self.assertIn("Unmatched Task selectors: 'task1'", output)
        self.assertFalse((self.work / "cancellation-requests.jsonl").exists())
        self.assertIn("Unknown Task 'task1'", self.cli("recover", "task1", success=False))
        for args in (("cancel", "task0", "--dry-run"), ("recover", "task0")):
            with self.subTest(args=args):
                output, report = self.probe(*args)
                self.assertIn("Task task0", output)
                self.assert_only_task0_read(report)

    def test_malformed_attempt_blocks_both_commands_only_when_selected(self):
        self.run_complete()
        write_record(record_path(self.work, "task1", "attempt.json"), {})
        env = self.cancellation_environment()
        requests = self.work / "cancellation-requests.jsonl"
        for args in (("-b", "recovery_fixture", "cancel", "task[01]"), ("recover", "task1")):
            output = self.cli(*args, env=env, success=False)
            self.assertIn("Malformed selected attempt for Task 'task1'", output)
            self.assertNotIn("Resolved submission", output)
            self.assertFalse(requests.exists())

        self.assertIn("No unresolved submissions", self.cli("recover", "task0"))
        output = self.cli("-b", "recovery_fixture", "cancel", "task0", env=env)
        self.assertIn("3 cancellation requests accepted", output)


class LogInventoryTests(SubmissionFixture):
    tasks = 3

    def configure_workflow(self):
        fail = shlex.quote(str(self.work / "fail"))
        self.write_workflow(f"if test -e {fail}; then cat {fail}; exit 8; fi; printf 'task log' && printf done > value")

    def retry_failed_computations(self, retries):
        fail = self.work / "fail"
        failed = []
        for retry in range(retries):
            fail.write_text(f"failure {retry}\n")
            options = ("--force",) if retry == 0 else ()
            self.cli("run", *options)
            self.settle()
            index = self.cli("logs", "task0", "--details")
            submission, = re.findall(r"task0__compute: failed; submission (\S+)", index)
            failed.append(submission)
        fail.unlink()
        self.cli("run")
        self.settle()
        return failed

    def measure_log(self, *args, instrument):
        if not instrument:
            return self.measure_command("logs", *args, instrument=False)
        output, report = self.probe("logs", *args)
        return output, {
            "task_visits": test_planning_io.path_operations(report, "listdir", "/tasks") * self.tasks,
            "history_listings": test_planning_io.path_operations(report, "listdir", "/attempts"),
            "selection_reads": test_planning_io.path_operations(report, "read", "/current.json"),
            "state_reads": test_planning_io.path_operations(report, "read", "/record-state.json"),
            "lock_opens": test_planning_io.path_operations(report, "file_opens", "/records.lock"),
        }

    def assert_inventory(self, counts, *, attempts, extra_reads, extra_locks):
        for key in ("task_visits", "history_listings", "selection_reads"):
            self.assertEqual(counts[key], self.tasks)
        # Inventory inspects each attempt and its archived intents. Only the
        # selected history, current jobs or public stream need further reads.
        for key, extra in (("state_reads", extra_reads), ("lock_opens", extra_locks)):
            self.assertGreaterEqual(counts[key], attempts)
            self.assertLessEqual(counts[key], 2 * attempts + extra)

    def test_current_index_and_stream_enumerate_recorded_tasks_once(self):
        self.run_complete()
        for args in (("task0",), ("task0__compute", "--no-pager")):
            output, counts = self.measure_log(*args, instrument=True)
            with self.subTest(args=args, counts=counts):
                if "--no-pager" in args:
                    self.assertIn("task log", output)
                else:
                    self.assertIn("task0__compute: complete", output)
                    self.assertNotIn("task1__", output)
                self.assert_inventory(counts, attempts=self.tasks, extra_reads=1,
                                      extra_locks=1 if "--no-pager" in args else 4)

    def test_selected_and_full_history_enumerate_every_attempt_once(self):
        self.run_complete()
        self.run_complete("--force")
        for selectors in (("task0",), ()):
            output, counts = self.measure_log(*selectors, "--history", instrument=True)
            selected = 1 if selectors else self.tasks
            with self.subTest(selectors=selectors, counts=counts):
                self.assertEqual(output.count("Historical attempt "), selected)
                self.assertEqual(output.count("compute: complete (historical)"), selected)
                self.assert_inventory(counts, attempts=2 * self.tasks, extra_reads=3 * selected,
                                      extra_locks=10 * selected)

    def test_retry_history_and_pinned_streams_share_one_inventory(self):
        self.run_complete()
        failed = self.retry_failed_computations(2)
        for args in (("task[0]", "--history", "--details"), ("task0__compute", "--no-pager"),
                     (failed[0], "--no-pager")):
            output, counts = self.measure_log(*args, instrument=True)
            with self.subTest(args=args, counts=counts):
                if "--history" in args:
                    self.assertIn("task0__compute: complete", output)
                    self.assertNotIn("task1__", output)
                    retries, previous = output.split("Historical attempt ")
                    self.assertIn("Historical submissions in current attempt", retries)
                    self.assertIn("task0__compute: complete (historical)", previous)
                    for submission in failed:
                        self.assertIn(f"task0__compute: failed (historical); submission {submission}", retries)
                    # Each retry adds two jobs plus two success-evidence
                    # checks for the failed computation.
                    self.assert_inventory(counts, attempts=2 * self.tasks, extra_reads=3,
                                          extra_locks=10 + 4 * len(failed))
                else:
                    pinned = args[0] == failed[0]
                    self.assertIn("failure 0" if pinned else "task log", output)
                    self.assertNotIn("failure 1", output)
                    extra = 0 if pinned else 1
                    self.assert_inventory(counts, attempts=2 * self.tasks, extra_reads=extra, extra_locks=extra)


class CleanupInventoryTests(SubmissionFixture):
    tasks = 3
    scenario = test_planning_io.PlanningObservationTests.scenario

    def configure_workflow(self):
        self.write_workflow("printf done > value")

    def measure(self, *, previous, instrument):
        measurements = {}
        for selectors in (("task0",), ()):
            command = ("clean", *selectors)
            if instrument:
                output, report = self.probe(*command)
                counts = {
                    "selection_reads": test_planning_io.path_operations(report, "read", "/current.json"),
                    "state_reads": test_planning_io.path_operations(report, "read", "/record-state.json"),
                    "lock_opens": test_planning_io.path_operations(report, "file_opens", "/records.lock"),
                }
            else:
                output, counts = self.measure_command(*command, instrument=False)
            selected = 1 if selectors else self.tasks
            self.assertIn(f"Cleanup preview — {selected} eligible", output)
            self.assertEqual(output.count("superseded attempt"), previous * selected)
            measurements[" ".join(command)] = counts
        return measurements

    def test_preview_reads_each_selection_once_including_previous_attempts(self):
        for previous in (0, 1):
            self.run_complete("--force")
            for command, counts in self.measure(previous=previous, instrument=True).items():
                with self.subTest(command=command, previous=previous, counts=counts):
                    selected = 1 if command == "clean task0" else self.tasks
                    # Inventory opens each attempt once. Then current work
                    # gets full eligibility checks and older work lists staging.
                    attempts = self.tasks * (1 + previous)
                    self.assertEqual(counts["selection_reads"], self.tasks)
                    self.assertGreaterEqual(counts["state_reads"], attempts)
                    self.assertLessEqual(counts["state_reads"], attempts + (1 + previous) * selected)
                    self.assertGreaterEqual(counts["lock_opens"], attempts)
                    self.assertLessEqual(counts["lock_opens"], attempts + (8 + previous) * selected)

    def change_after_intent(self, *selectors, **changes):
        result, = self.scenario([["clean", "--delete", *selectors]], [
            {"pass": 0, "after": "published:cleanup.json", **changes},
        ])
        return result

    def test_changed_attempt_with_same_id_after_cleanup_intent_protects_work(self):
        self.run_complete()
        attempts = self.task_attempts()
        for task, selectors in (("task0", ["task0"]), ("task1", ["--attempt", attempts["task1"]])):
            with self.subTest(task=task):
                restore_individual(self.work, task)
                record = record_path(self.work, task, "attempt.json")
                original = read_record(record)
                changed = {**original, "result_dir": "replacement"}
                refused = self.change_after_intent(*selectors, write={str(record): changed})
                write_record(record, original)
                self.assertNotEqual(refused["exit_code"], 0, refused["output"])
                self.assertIn("attempt changed", refused["output"])
                self.assertTrue((self.work / "work" / task / attempts[task]).exists())

    def test_removing_ownership_after_work_selection_refuses_deletion(self):
        self.run_complete("task0")
        restore_individual(self.work, "task0")
        refused = self.change_after_intent("task0", remove=[str(self.work / ".gwf/gwflow/owner.json")])
        self.assertNotEqual(refused["exit_code"], 0, refused["output"])
        self.assertIn("ownership evidence changed", refused["output"])
        self.assertTrue(list((self.work / "work/task0").iterdir()))

    def test_selection_replaced_after_intent_keeps_both_attempts(self):
        self.run_complete("task0")
        selection = next(self.work.glob(".gwf/gwflow/owners/*/tasks/task0/current.json"))
        first = json.loads(selection.read_text())
        self.run_complete("--force", "task0")
        restore_individual(self.work, "task0")
        kept = self.change_after_intent("task0", write={str(selection): first})
        self.assertEqual(kept["exit_code"], 0, kept["output"])
        self.assertEqual(kept["output"].count("superseded attempt"), 2)
        self.assertEqual(len(list((self.work / "work/task0").iterdir())), 2)


class CleanupOwnershipTests(SubmissionFixture):
    scenario = test_planning_io.PlanningObservationTests.scenario

    def configure_workflow(self):
        self.write_workflow("printf done > value")

    def complete_transfers(self, transfers):
        self.run_complete()
        attempt = self.task_attempts()["task0"]
        for _ in range(transfers - 1):
            (self.work / "results/task0/value").unlink()
            self.run_complete("task0")
        self.assertEqual(self.task_attempts()["task0"], attempt)
        return attempt

    def measure(self, *, transfers, instrument):
        def clean(*args):
            if not instrument:
                return self.measure_command("clean", *args, instrument=False)
            output, report = self.probe("clean", *args)
            paths = [item for phase in report["paths"].values() for item in phase.items()]
            return output, {
                "lock_opens": test_planning_io.path_operations(report, "file_opens", "/records.lock"),
                "marker_creations": sum(n for path, n in paths
                                        if path.startswith("symlink:") and "/.record-access-" in path),
            }

        attempt = self.complete_transfers(transfers)
        workspace = self.work / "work/task0" / attempt
        staging = list((self.work / ".gwf/gwflow/staging" / attempt).iterdir())
        self.assertEqual(len(staging), transfers)
        preview, before = clean()
        self.assertIn(f"{self.tasks} eligible", preview)
        receipt, after = clean("task0", "--delete")
        self.assertIn("1 removed", receipt)
        for path in [workspace, *staging]:
            self.assertIn(f"Known removed: {path}", receipt)
            self.assertFalse(path.exists())
        self.assert_reusable_results()
        return {"clean": before, "clean task0 --delete": after}

    def test_compacted_cleanup_bounds_record_locks_and_markers(self):
        for command, counts in self.measure(transfers=3, instrument=True).items():
            with self.subTest(command=command):
                self.assertGreater(counts["lock_opens"], 0)
                self.assertEqual(counts["marker_creations"], counts["lock_opens"])
                # Three transfers used 17 and 97 sessions before grouping.
                self.assertLessEqual(counts["lock_opens"], 14 if command == "clean" else 83)

    def test_explicit_cleanup_groups_ownership_for_every_transfer_and_recheck(self):
        attempt = self.complete_transfers(3)
        restore_individual(self.work, "task0")
        command = ("clean", "--attempt", attempt)
        preview, before = self.probe(*command)
        receipt, after = self.probe(*command, "--delete")
        self.assertIn("1 eligible", preview)
        self.assertIn("1 removed", receipt)
        evidence = ["cleanup.json", "ready.json"] + ["staging.json"] * 3
        self.assertEqual(before["cleanup_sessions"], [evidence])
        # Initial eligibility, deletion recheck and a fresh check for each
        # directory being removed (workspace and three staging directories).
        self.assertEqual(after["cleanup_sessions"], [evidence] * 6)

    def test_bad_staging_evidence_is_reported_from_the_same_check(self):
        self.run_complete()
        restore_individual(self.work, "task0")
        write_record(record_path(self.work, "task0", "operations/*/staging.json"), {})
        preview, report = self.probe("clean")
        self.assertIn("Blocked — Missing or malformed transfer staging ownership", preview)
        self.assertIn("Staging paths unavailable", preview)
        self.assertEqual(report["cleanup_sessions"], [["cleanup.json", "ready.json", "staging.json"]])

    def test_changed_staging_evidence_after_path_selection_protects_work(self):
        self.run_complete()
        attempt = self.task_attempts()["task0"]
        restore_individual(self.work, "task0")
        staging = record_path(self.work, "task0", "operations/*/staging.json")
        original = read_record(staging)
        command = ["clean", "--attempt", attempt, "--delete"]
        refused, = self.scenario([command], [
            {"pass": 0, "after": "published:cleanup.json", "write": {str(staging): {}}},
        ])
        self.assertNotEqual(refused["exit_code"], 0)
        self.assertIn("malformed transfer staging ownership", refused["output"])
        workspace = self.work / "work/task0" / attempt
        self.assertTrue(workspace.exists())
        write_record(staging, original)
        self.assertIn(f"Known removed: {workspace}", self.cli(*command))
        workspace.mkdir()
        (workspace / "keep").touch()
        self.assertIn("Blocked", self.cli(*command, success=False))
        self.assertTrue((workspace / "keep").exists())


class CommandDirectoryFaultTests(SubmissionFixture):
    scenario = test_planning_io.PlanningObservationTests.scenario

    def setUp(self):
        super().setUp()
        (self.work / "retry").touch()
        self.run_complete()

    def test_replacing_the_guard_parent_during_cleanup_publication_preserves_work(self):
        result, = self.scenario(
            [["clean", "task0", "--delete"]],
            [{"pass": 0, "after": "published:record-state.json",
              "replace_parent": [str(self.work / ".gwf")], "restore": ["gwflow"]}],
        )
        self.assertNotEqual(result["exit_code"], 0, result)
        self.assertIn("Managed directory changed", result["output"])
        self.assertEqual(result["directories_before"], result["directories_after"])
        self.assertTrue(list((self.work / "work/task0").iterdir()))
        self.assertEqual((self.work / "results/task0/value").read_text(), "done")

    def test_symlink_to_displaced_records_blocks_logs_and_cleanup(self):
        owners = self.work / ".gwf/gwflow/owners"
        saved = self.work / "saved"
        results = self.scenario(
            [["logs", "task0", "--history"], ["clean", "task0", "--delete"]],
            [{"pass": 0, "after": str(owners.parent / "owner.json"),
              "rename": {str(owners): str(saved)}, "symlink": {str(owners): str(saved)}}],
        )
        for result in results:
            self.assertNotEqual(result["exit_code"], 0, result)
            self.assertIn("symlink", result["output"])
            self.assertEqual(result["directories_before"], result["directories_after"])
        self.assertTrue(list((self.work / "work/task0").iterdir()))
        self.assertFalse(list(saved.rglob(".record-access-*")))

    def test_missing_results_root_keeps_workspace_and_logs_available(self):
        results = self.work / "results"
        results.rename(self.work / "offline")
        receipt = self.cli("clean", "task0", "--delete")
        self.assertIn("keep work for retry or repair", receipt)
        self.assertFalse(results.exists())
        self.assertTrue(list((self.work / "work/task0").iterdir()))
        self.assertIn("task0__compute", self.cli("logs", "task0", "--history"))
