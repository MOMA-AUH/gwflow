"""Per-output cleanup through installed commands and managed workers."""

import errno
import json
import os
import shlex
import shutil
import subprocess
import sys
import time

from gwf.backends.local import Client, get_socket_path
from gwflow.storage import owned_files

import test_cleanup
import test_exposed_outputs
import test_managed_recovery
import test_planning_io
import test_slurm_identity
from record_fixtures import read_record, record_path, write_record
from support import FIXTURES, LocalBackendTestCase


class CompositeCleanupTests(LocalBackendTestCase):
    probe = test_planning_io.PlanningObservationTests.probe
    snapshot = test_cleanup.CompletedWorkCleanupTests.snapshot
    slurm_environment = test_managed_recovery.ManagedCoordinationTests.slurm_environment
    submissions = test_slurm_identity.SlurmIdentityTests.submissions
    inject = test_managed_recovery.ManagedCoordinationTests.inject
    job_fault = test_exposed_outputs.ExposedOutputTests.job_fault

    def configure_workflow(self):
        self.library = self.work / "library.py"
        shutil.copy(FIXTURES / "composites.py", self.library)
        self.workflow = self.work / "workflow.py"
        self.workflow.write_text("""
from gwflow import Workflow
from library import Pair

gwf = Workflow()
gwf.task(Pair("input.txt"))
""")
        self.results = self.work / "results/Pair"
        self.left = self.results / "branch/outputs/left/value.txt"
        self.right = self.results / "Right/value.txt"
        self.summary = self.results / "Join/summary.txt"
        self.diagnostics = self.results / "Join/diagnostics.txt"

    def test_explicit_cleanup_checks_composite_ownership_from_one_inventory(self):
        self.run_complete()
        attempts = self.task_attempts()
        selection = ("clean", "--attempt", attempts["Pair/Right"])
        preview, report = self.probe(*selection)
        self.assertIn("1 eligible", preview)
        self.assertNotIn("Output ", preview)
        self.assertEqual(test_planning_io.path_operations(report, "read", "/current.json"), len(attempts))

        self.workflow.write_text("""
from gwflow import Workflow
from library import Inner
gwf = Workflow()
gwf.task(Inner("input.txt"), result_dir="Pair/Right")
""")
        before = self.snapshot()
        self.assertIn("ownership conflict", self.cli(*selection, "--delete", success=False))
        self.assertEqual(self.snapshot(), before)

    def prepare_output_cleanup(self, unrelated, files):
        if files == 1:
            self.library.write_text(self.library.read_text().replace(
                '    task.retain("report",', '''    task.retain("first", source=inner.outputs["value"])
    task.retain("second", source=right.outputs["text"])
    task.retain("report",'''))
        self.add_unrelated_tasks(unrelated)
        self.run_complete()
        previous = self.task_attempts()
        self.run_complete("--force")
        self.assertEqual(len(previous), 5 + unrelated)
        return previous

    def measure_output_cleanup(self, previous, files, *, instrument) -> dict:
        directory = self.make_workdir()
        env = os.environ.copy()
        if instrument:
            # Run the same filesystem probe in the installed command and
            # each fresh declaration interpreter, excluding the supervisor.
            shutil.copy(FIXTURES / "planning_probe.py", directory)
            (directory / "sitecustomize.py").write_text("""
import atexit, json, os, sys
from pathlib import Path
from planning_probe import Probe

if "gwflow.supervision.inspection" not in sys.orig_argv:
    probe = Probe()
    probe.__enter__()
    @atexit.register
    def save():
        probe.__exit__()
        name = f"declaration-{os.getpid()}" if "clean-snapshot" in sys.argv else "frontend"
        Path(__file__).with_name(name + ".json").write_text(json.dumps(probe.report()))
""")
            env["PYTHONPATH"] = str(directory) + os.pathsep + env.get("PYTHONPATH", "")
        start = time.perf_counter()
        receipt = self.cli("clean", "Pair", "--delete", env=env)
        elapsed = time.perf_counter() - start
        self.assertIn(f"Output {self.summary}: Kept", receipt)
        for path in self.left, self.right, self.diagnostics:
            remove = files == 3 or path == self.diagnostics
            self.assertIn(f"Output {path}: {'Removed' if remove else 'Kept'}", receipt)
            self.assertEqual(path.exists(), not remove)
        if not instrument:
            return {"seconds": elapsed}

        def counts(paths):
            reports = [json.loads(path.read_text()) for path in paths]

            def total(operation, suffix):
                return sum(test_planning_io.path_operations(report, operation, suffix) for report in reports)

            return {
                "processes": len(reports),
                "task_visits": total("listdir", "/tasks") * len(previous),
                "history_listings": total("listdir", "/attempts"),
                "selection_reads": total("read", "/current.json"),
                "state_reads": total("read", "/record-state.json"),
                "previous_state_reads": sum(total("read", f"/{identifier}/record-state.json")
                                            for identifier in previous.values()),
            }

        return {"frontend": counts([directory / "frontend.json"]),
                "declarations": counts(directory.glob("declaration-*.json"))}

    def test_deleting_three_internal_outputs_discovers_attempt_history_once(self):
        previous = self.prepare_output_cleanup(unrelated=2, files=3)
        counts = self.measure_output_cleanup(previous, 3, instrument=True)
        with self.subTest(counts=counts):
            self.assertEqual(counts["frontend"]["task_visits"], len(previous))
            self.assertEqual(counts["frontend"]["history_listings"], len(previous))
            # Each old attempt gets an inventory read. Only selected older
            # attempts also need staging evidence for their work receipts.
            self.assertEqual(counts["frontend"]["previous_state_reads"], len(previous) + 5)
            self.assertEqual(counts["declarations"]["processes"], 6)
            for name in ("task_visits", "history_listings", "selection_reads", "state_reads"):
                self.assertEqual(counts["declarations"][name], 0)

    def test_pair_preview_identifies_each_owned_file_without_changing_work_or_results(self):
        self.run_complete()
        unrelated = self.results / "branch/notes.txt"
        unrelated.write_text("keep")
        attempts = self.task_attempts()
        before = self.snapshot()
        with Client.connect(get_socket_path(self.work)) as client:
            jobs = client.status()
        preview = self.cli("clean", "Pair")
        self.assertNoSubmissions(preview)
        with Client.connect(get_socket_path(self.work)) as client:
            self.assertEqual(client.status(), jobs)
        self.assertIn("No files removed", preview)
        self.assertIn("Work cleanup preview — 5 eligible", preview)
        self.assertIn("Retained outputs — 3 eligible, 1 kept", preview)
        for owner, path, reason in (
                ("Pair/Inner/Left.v1__A__B", self.left, "Eligible — internal to Pair, Completion checked, readers finished"),
                ("Pair/Right", self.right, "Eligible — internal to Pair, Completion checked, readers finished"),
                ("Pair/Join", self.diagnostics, "Eligible — internal to Pair"),
                ("Pair/Join", self.summary, "Kept — exposed to the Workflow")):
            section = preview.split(f"Task {owner}\n")[1].split("\nTask ")[0]
            self.assertIn("Attempt: " + attempts[owner], section)
            self.assertIn("Workspace:", section)
            self.assertIn("Staging group:", section)
            self.assertIn(f"Output {path}: {reason}", section)
        self.assertEqual(preview.count("    Output "), 4)
        self.assertNotIn(str(unrelated), preview)
        self.assertEqual(before, self.snapshot())
        self.assertEqual(self.task_attempts(), attempts)

    def test_clean_completed_inputs_once_and_reuse_summary_for_new_outside(self):
        trace = self.work / "trace"
        self.library.write_text(self.library.read_text().replace(
            "cat {a}", f"echo Join >> {shlex.quote(str(trace))}; cat {{a}}"))
        self.run_complete()
        history = self.cli("logs", "Pair/Join", "--history", "--details")
        attempts = self.task_attempts()
        unrelated = self.results / "notes"
        unrelated.write_text("keep")
        summary = self.summary.stat().st_ino
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertEqual(self.left.read_text(), "hello\n")
        self.assertEqual(self.right.read_text(), "extra\n")
        receipt = self.cli("clean", "Pair", "--delete")
        removed = self.left, self.right, self.diagnostics
        for path in removed:
            self.assertIn(f"Output {path}: Removed", receipt)
            self.assertFalse(path.exists())
        self.assertIn("public results and bookkeeping preserved", receipt)
        self.assertIn(f"Output {self.summary}: Kept", receipt)
        repeated = self.cli("clean", "Pair", "--delete")
        for path in removed:
            self.assertIn(f"Output {path}: Already removed", repeated)
        self.assertIn("No files removed", repeated)
        self.assertNoSubmissions(self.cli("run", "Pair/Right"))
        self.assertNoSubmissions(self.cli("run"))
        self.cli("wait", "Pair", "--timeout", "10")
        self.assertEqual(self.task_attempts(), attempts)
        self.assertEqual(self.cli("logs", "Pair/Join", "--history", "--details"), history)
        self.workflow.write_text(self.workflow.read_text().replace("gwf.task(", "pair = gwf.task(") + """
from library import Left
gwf.task(Left(pair.outputs["report"]), alias="Outside")
""")
        self.assertIn("Submitted 3 jobs", self.run_complete("Outside"))
        self.assertEqual((self.work / "results/Outside/value.txt").read_text(), "hello\nextra\n")
        self.assertEqual(self.summary.stat().st_ino, summary)
        self.assertEqual(trace.read_text(), "Join\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual((self.work / "input.txt").read_text(), "hello\n")
        self.assertEqual((self.work / "extra.txt").read_text(), "extra\n")
        self.assertEqual(unrelated.read_text(), "keep")
        for path in removed:
            self.assertFalse(path.exists())

    def test_selecting_one_pair_leaves_another_instance_untouched(self):
        self.workflow.write_text(self.workflow.read_text().split("gwf.task(")[0] + '''
for key in ("A", "B"):
    gwf.task(Pair("input.txt"), key=key)
''')
        self.run_complete()

        def attempts():
            return {row["name"]: row["attempt_id"] for row in json.loads(
                self.cli_result("status", "--json", "--details", "*").stdout)["tasks"]}

        before = attempts()
        untouched = self.work / "results/Pair__B"
        files = {path: path.read_bytes() for path in untouched.rglob("*") if path.is_file()}
        owner = "Pair__A/Join"
        self.cli("clean", "--attempt", before[owner], "--delete")
        selected = self.work / "results/Pair__A/Join/diagnostics.txt"
        self.assertTrue(selected.exists())
        receipt = self.cli("clean", "Pair__A", "--delete")
        self.assertNotIn("Pair__B", receipt)
        self.assertIn(f"Output {selected}: Removed", receipt)
        self.assertNotIn("No files removed", receipt)
        self.assertFalse(selected.exists())
        self.assertFalse((self.work / "results/Pair__A/Right/value.txt").exists())
        self.assertFalse((self.work / "results/Pair__A/branch/outputs/left/value.txt").exists())
        self.assertEqual({path: path.read_bytes() for path in untouched.rglob("*") if path.is_file()}, files)
        self.assertEqual(before, attempts())
        self.assertNoSubmissions(self.cli("run"))

    def cleanup_command(self, phase, owner="Pair/Join", selector=None):
        return [sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), phase, owner,
                "clean", selector or owner, "--delete"]

    def test_cleanup_without_native_no_replace_rename_preserves_reuse(self):
        self.run_complete()
        for error, selector, path in (("EINVAL", "Pair/Join", self.diagnostics),
                                      ("ENOSYS", "Pair/Inner", self.left),
                                      ("EOPNOTSUPP", "Pair/Right", self.right)):
            with self.subTest(error=error):
                receipt = self.interrupt_cleanup("rename_error_" + error, 0, owner=selector)
                self.assertIn(f"Output {path}: Removed", receipt)
                self.assertFalse(path.exists())
                self.assertEqual(list(path.parent.glob(".gwflow-clean-*")), [])
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertIn("3 already removed", self.cli("clean", "Pair", "--delete"))
        self.assertNoSubmissions(self.cli("run"))

    def test_move_errors_preserve_the_original_and_allow_retry(self):
        self.run_complete()
        original = self.diagnostics.stat()
        for error, message in (("EIO", os.strerror(errno.EIO)), ("EINVAL:busy_output", "injected busy output")):
            with self.subTest(error=error):
                receipt = self.interrupt_cleanup("rename_error_" + error, 1)
                self.assertIn(message, receipt)
                self.assertEqual(self.diagnostics.stat().st_ino, original.st_ino)
                self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
                self.assertEqual(set(self.summary.parent.iterdir()), {self.summary, self.diagnostics})
        self.assertIn(f"Output {self.diagnostics}: Removed", self.cli("clean", "Pair/Join", "--delete"))

    def test_fallback_never_replaces_a_concurrent_destination(self):
        self.run_complete()
        original = self.diagnostics.stat()
        self.interrupt_cleanup("rename_error_EINVAL:output_collision", 1)
        occupied, = self.summary.parent.glob(".gwflow-clean-*")
        self.assertTrue(occupied.is_symlink())
        self.assertEqual(occupied.read_text(), "hello\nextra\n")
        self.assertEqual(self.diagnostics.stat().st_ino, original.st_ino)
        self.assertIn("Uncertain", self.cli("clean", "Pair/Join", "--delete", success=False))
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")

    def test_fallback_preserves_both_files_when_the_source_is_swapped_at_move(self):
        self.run_complete()
        saved = self.work / "original"

        def substitute():
            self.diagnostics.rename(saved)
            shutil.copy2(saved, self.diagnostics)

        code, receipt = self.during_cleanup(substitute, phase="rename_error_EINVAL:gate_output_move")
        self.assertNotEqual(code, 0, receipt)
        self.assertIn("changed", receipt)
        self.assertIn("Uncertain", self.cli("clean", "Pair/Join", "--delete", success=False))
        self.assertEqual(saved.read_text(), "12 summary\n")
        self.assertEqual(self.detached_diagnostics().read_text(), "12 summary\n")

    def test_fallback_detects_an_edit_during_directory_sync_even_if_mtime_is_restored(self):
        self.run_complete()

        def edit():
            moved = self.detached_diagnostics()
            before = moved.stat()
            # Some shared filesystems report ctime in whole seconds.
            time.sleep(1.05)
            moved.write_text("00 changed\n")
            os.utime(moved, ns=(before.st_atime_ns, before.st_mtime_ns))

        code, receipt = self.during_cleanup(edit, phase="rename_error_EINVAL:gate_private_sync")
        self.assertNotEqual(code, 0, receipt)
        self.assertIn("Uncertain", self.cli("clean", "Pair/Join", "--delete", success=False))
        self.assertEqual(self.detached_diagnostics().read_text(), "00 changed\n")

    def test_fallback_resumes_after_unlink_and_after_private_directory_removal(self):
        self.run_complete()
        self.interrupt_cleanup("rename_error_missing:during_removal", 94)
        private, = self.summary.parent.glob(".gwflow-clean-*")
        self.assertEqual(list(private.iterdir()), [])
        self.interrupt_cleanup("after_private_removal", 134)
        self.assertFalse(private.exists())
        self.assertIn("Already removed", self.cli("clean", "Pair/Join", "--delete"))
        self.assertNoSubmissions(self.cli("run"))

    def test_verified_fallback_move_requires_its_original_directory_to_resume(self):
        self.run_complete()
        original = self.diagnostics.stat()
        self.interrupt_cleanup("rename_error_ENOSYS:verified_move", 133)
        private, = self.summary.parent.glob(".gwflow-clean-*")
        moved, = private.iterdir()
        self.assertEqual(moved.stat().st_ino, original.st_ino)
        saved = self.work / "saved"
        private.rename(saved)
        for scenario in ("missing", "replacement", "symlink"):
            with self.subTest(scenario=scenario):
                if scenario == "replacement":
                    private.mkdir()
                if scenario == "symlink":
                    private.rmdir()
                    private.symlink_to(saved)
                refused = self.cli("clean", "Pair/Join", "--delete", success=False)
                self.assertIn(f"Output {self.diagnostics}: Uncertain", refused)
                self.assertEqual((saved / moved.name).read_text(), "12 summary\n")
        private.unlink()
        saved.rename(private)
        receipt = self.cli("clean", "Pair/Join", "--delete")
        self.assertIn(f"Output {self.diagnostics}: Removed", receipt)
        self.assertEqual(list(self.summary.parent.iterdir()), [self.summary])
        self.assertNoSubmissions(self.cli("run"))

    def interrupt_cleanup(self, phase, expected, **options):
        result = subprocess.run(self.cleanup_command(phase, **options), cwd=self.work,
                                text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        return result.stdout + result.stderr

    def detached_diagnostics(self):
        remaining, = (path for path in self.summary.parent.rglob("*") if path.is_file() and path != self.summary)
        return remaining

    def during_cleanup(self, change, *, env=None, phase="gate_output_intent", owner="Pair/Join"):
        with subprocess.Popen(self.cleanup_command(phase, owner), cwd=self.work, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env) as process:
            try:
                self.wait_for((self.work / "output-held").exists)
                change()
            finally:
                (self.work / "output-release").touch()
            stdout, stderr = process.communicate(timeout=30)
        return process.returncode, stdout + stderr

    def public_mapping(self):
        mapping = self.work / "published.txt"
        mapping.write_text("summary")
        (self.work / "settings.py").write_text(
            "from pathlib import Path\npublished = Path(__file__).with_name('published.txt').read_text()\n")
        self.library.write_text("import settings\n" + self.library.read_text().replace(
            'source=join.outputs["summary"]', 'source=join.outputs[settings.published]'))
        return mapping

    def test_late_exposure_stops_deletion_before_file_or_work_removal(self):
        mapping = self.public_mapping()
        self.run_complete()
        code, receipt = self.during_cleanup(lambda: mapping.write_text("diagnostics"))
        self.assertNotEqual(code, 0, receipt)
        self.assertIn("declarations changed", receipt)
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        preview = self.cli("clean", "Pair/Join")
        self.assertIn("Work cleanup preview — 1 eligible", preview)
        self.assertIn(f"Output {self.diagnostics}: Kept — exposed", preview)
        self.assertNotIn("Eligible — internal", preview)
        mapping.write_text("summary")
        self.assertIn(f"Output {self.diagnostics}: Removed", self.cli("clean", "Pair/Join", "--delete"))

    def test_enclosing_attempt_change_after_intent_keeps_the_installed_file(self):
        self.run_complete()
        current, = self.work.glob(".gwf/gwflow/owners/*/tasks/Pair/current.json")
        previous = current.read_text()
        self.run_complete("--force")
        selected = current.read_text()
        self.assertNotEqual(previous, selected)
        code, receipt = self.during_cleanup(lambda: current.write_text(previous))
        self.assertNotEqual(code, 0, receipt)
        self.assertIn(f"Output {self.diagnostics}: Uncertain", receipt)
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        current.write_text(selected)
        self.assertIn(f"Output {self.diagnostics}: Removed", self.cli("clean", "Pair/Join", "--delete"))

    def test_damage_to_omitted_historical_reader_after_intent_stops_detachment(self):
        original = self.workflow.read_text()
        self.workflow.write_text(original.replace("gwf.task(", "pair = gwf.task(") + """
from library import Left
gwf.task(Left(pair.outputs["report"]), alias="Outside")
""")
        self.run_complete()
        older = record_path(self.work, "Outside", "attempt.json")
        evidence = read_record(older)
        self.run_complete("Outside", "--force")
        self.assertNotEqual(older, record_path(self.work, "Outside", "attempt.json"))
        self.workflow.write_text(original)
        self.library.write_text(self.library.read_text().replace(
            'source=join.outputs["summary"]', 'source=join.outputs["diagnostics"]'))
        self.run_complete("Pair")
        code, receipt = self.during_cleanup(lambda: write_record(older, {}))
        self.assertNotEqual(code, 0, receipt)
        self.assertIn(f"Output {self.summary}: Uncertain", receipt)
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        write_record(older, evidence)
        self.assertIn(f"Output {self.summary}: Removed", self.cli("clean", "Pair/Join", "--delete"))

    def change_during_detached_accounting(self, env, change):
        wrapper = self.work / "accounting" / "sacct"
        wrapper.parent.mkdir()
        original = shutil.which("sacct", path=env["PATH"])
        assert original is not None
        wrapper.write_text(f'#!/bin/sh\ncd {shlex.quote(str(self.work))} || exit 1\n'
                           f'if ! test -f results/Pair/Join/diagnostics.txt; then {change}; fi\n'
                           f'exec {shlex.quote(original)} "$@"\n')
        wrapper.chmod(0o700)
        changed = {**env, "PATH": str(wrapper.parent) + os.pathsep + env["PATH"]}
        return self.cli("clean", "Pair/Join", "--delete", env=changed, success=False)

    def test_edited_mapping_during_last_slurm_query_preserves_detached_bytes(self):
        mapping = self.public_mapping()
        env, _ = self.complete_slurm_pair(0)
        receipt = self.change_during_detached_accounting(env, "printf diagnostics > published.txt")
        self.assertIn("declarations changed", receipt)
        self.assertEqual(mapping.read_text(), "diagnostics")
        self.assertEqual(self.detached_diagnostics().read_text(), "12 summary\n")
        mapping.write_text("summary")
        self.assertIn(f"Output {self.diagnostics}: Removed", self.cli("clean", "Pair/Join", "--delete", env=env))

    def test_changed_child_bindings_in_completion_during_final_accounting_stop_unlink(self):
        env, _ = self.complete_slurm_pair(0)
        completion = record_path(self.work, "Pair", "operations/*/completion.json")
        original = read_record(completion)
        state = completion.parents[2] / "record-state.json"
        changed = json.loads(state.read_text())
        changed["records"][str(completion.relative_to(state.parent))]["producers"] = {}
        (self.work / "changed.json").write_text(json.dumps(changed))
        receipt = self.change_during_detached_accounting(env, f"cp changed.json {shlex.quote(str(state))}")
        self.assertIn(f"Output {self.diagnostics}: Uncertain", receipt)
        self.assertEqual(read_record(completion)["producers"], {})
        self.assertEqual(self.detached_diagnostics().read_text(), "12 summary\n")
        write_record(completion, original)
        self.assertIn(f"Output {self.diagnostics}: Removed", self.cli("clean", "Pair/Join", "--delete", env=env))

    def test_replaced_submission_lock_during_final_accounting_stops_unlink(self):
        env, _ = self.complete_slurm_pair(0)
        receipt = self.change_during_detached_accounting(
            env, "mv .gwf/gwflow-submission.lock saved-lock && touch .gwf/gwflow-submission.lock")
        self.assertIn(f"Output {self.diagnostics}: Uncertain", receipt)
        self.assertEqual(self.detached_diagnostics().read_text(), "12 summary\n")
        (self.work / "saved-lock").replace(self.work / ".gwf/gwflow-submission.lock")
        self.assertIn(f"Output {self.diagnostics}: Removed", self.cli("clean", "Pair/Join", "--delete", env=env))

    def test_public_result_damage_during_final_accounting_stops_unlink(self):
        env, _ = self.complete_slurm_pair(0)
        receipt = self.change_during_detached_accounting(env, "printf altered >> results/Pair/Join/summary.txt")
        self.assertIn(f"Output {self.diagnostics}: Uncertain", receipt)
        self.assertEqual(self.summary.read_text(), "hello\nextra\naltered")
        self.assertEqual(self.detached_diagnostics().read_text(), "12 summary\n")

    def test_slurm_activity_after_intent_or_detachment_protects_the_bytes(self):
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=env)
        self.finish()
        jobs = self.submissions()
        join = next(job for job in jobs if "__combine__" in job["name"])
        overrides = self.work / "slurm-observations.json"

        def late_activity():
            overrides.write_text(json.dumps({"squeue": {join["id"]: {"state": "RUNNING"}}}))

        code, receipt = self.during_cleanup(late_activity, env=env)
        self.assertEqual(code, 0, receipt)
        self.assertIn(f"Output {self.diagnostics}: Kept — active producer Pair/Join", receipt)
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        for marker in (overrides, self.work / "output-held", self.work / "output-release"):
            marker.unlink()
        code, receipt = self.during_cleanup(late_activity, phase="gate_detached", env=env)
        self.assertNotEqual(code, 0, receipt)
        self.assertIn(f"Output {self.diagnostics}: Uncertain", receipt)
        self.assertIn(join["name"], receipt)
        self.assertEqual(self.detached_diagnostics().read_text(), "12 summary\n")
        overrides.unlink()
        self.assertIn(f"Output {self.diagnostics}: Removed", self.cli("clean", "Pair/Join", "--delete", env=env))
        self.assertEqual(list(self.summary.parent.iterdir()), [self.summary])
        self.assertNoSubmissions(self.cli("run", env=env))
        self.assertEqual(self.submissions(), jobs)

    def add_unrelated_tasks(self, unrelated):
        with self.workflow.open("a") as declaration:
            declaration.write("from library import Left\n")
            for i in range(unrelated):
                declaration.write(f"gwf.task(Left('input.txt'), alias='Unrelated{i}')\n")

    def complete_slurm_pair(self, unrelated):
        self.add_unrelated_tasks(unrelated)
        return test_slurm_identity.complete_slurm_workflow(self)

    def test_internal_output_rechecks_batch_the_boundary_and_exclude_independent_tasks(self):
        env, jobs = self.complete_slurm_pair(1)
        boundary = sorted(job["id"] for job in jobs if not job["name"].startswith("Unrelated"))
        owner = sorted(job["id"] for job in jobs if "Join__" in job["name"])
        self.assertEqual((len(boundary), len(owner)), (13, 3))
        receipt, calls, batches = test_slurm_identity.recorded_cleanup(
            self, env, "Pair/Join", "--delete", backend="local")
        self.assertIn(f"Output {self.diagnostics}: Removed", receipt)
        # Preview, output intent, detachment, then the three work checks.
        self.assertEqual(calls, ["squeue", "sacct"] * 6)
        self.assertEqual(batches, [boundary] * 3 + [owner] * 3)
        repeated, calls, batches = test_slurm_identity.recorded_cleanup(self, env, "Pair/Join")
        self.assertIn(f"Output {self.diagnostics}: Already removed", repeated)
        self.assertEqual(calls, ["squeue", "sacct"])
        self.assertEqual(batches, [owner])

    def test_only_left_is_cleaned_after_both_readers_settle_even_with_a_late_job(self):
        source = self.library.read_text().split("    inner = task.task(")[0]
        self.library.write_text(source + f'''
    left = task.task(Left(source))
    right = task.task(Right("extra.txt"))
    trace = {shlex.quote(str(self.work / "trace.txt"))!r}
    task.task(Left(left.outputs["text"], trace="echo Sibling >> " + trace + "; "), alias="Sibling")
    join = task.task(Join(left.outputs["text"], right.outputs["text"], trace="echo Join >> " + trace + "; "))
    task.retain("report", source=join.outputs["summary"])
    return task
''')
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=env)
        self.finish()
        attempts = self.task_attempts(env=env)
        jobs = self.submissions()
        sibling = next(job for job in jobs if "Sibling__write__" in job["name"])
        overrides = self.work / "slurm-observations.json"
        left = self.results / "Left/value.txt"
        self.assertIn(f"Output {left}: Eligible", self.cli("clean", "Pair/Left", env=env))

        def late_reader():
            overrides.write_text(json.dumps({"squeue": {sibling["id"]: {"state": "PENDING"}}}))

        code, receipt = self.during_cleanup(late_reader, owner="Pair/Left", env=env)
        self.assertEqual(code, 0, receipt)
        self.assertIn(f"Output {left}: Kept — active reader Pair/Sibling", receipt)
        self.assertEqual(left.read_text(), "hello\n")
        overrides.unlink()
        receipt = self.cli("clean", "Pair/Left", "--delete", env=env)
        self.assertIn(f"Output {left}: Removed", receipt)
        self.assertNotIn(str(self.right), receipt)
        self.assertNoSubmissions(self.cli("run", env=env))
        self.assertEqual(self.submissions(), jobs)
        self.assertEqual(self.task_attempts(env=env), attempts)
        self.assertEqual(self.trace(), {"Join": 1, "Sibling": 1})
        self.assertFalse(left.exists())
        self.assertEqual((self.results / "Sibling/value.txt").read_text(), "hello\n")
        self.assertEqual(self.right.read_text(), "extra\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")

    def test_partial_cleanup_reports_uncertainty_and_preserves_checked_work(self):
        self.run_complete()
        receipt = self.interrupt_cleanup("output_error_after_unlink", 1)
        self.assertIn(f"Output {self.diagnostics}: Uncertain", receipt)
        self.assertNotIn("No files removed", receipt)
        self.assertFalse(self.diagnostics.exists())
        self.assertIn("Work cleanup preview — 1 eligible", self.cli("clean", "Pair/Join"))
        self.assertIn("Already removed", self.cli("clean", "Pair/Join", "--delete"))
        self.assertNoSubmissions(self.cli("run"))

    def test_interruption_between_outputs_and_before_work_intent_preserves_reuse(self):
        source = self.library.read_text().replace('outputs=["summary", "diagnostics"]',
                                                  'outputs=["summary", "diagnostics", "unused"]')
        self.library.write_text(source.replace('wc -c summary > diagnostics', 'wc -c summary > diagnostics; echo yes > unused'))
        self.run_complete()
        unused = self.summary.with_name("unused.txt")
        work = self.work / "work"
        before = {path: path.read_bytes() for path in work.rglob("*") if path.is_file()}
        attempts = self.task_attempts()
        history = self.cli("logs", "Pair/Join", "--history", "--details")
        metadata = self.work / ".gwf/gwflow"
        count = len(list(metadata.rglob("*")))
        self.interrupt_cleanup("between_outputs", 131)
        self.assertFalse(self.diagnostics.exists())
        self.assertEqual(unused.read_text(), "yes\n")
        self.assertNoSubmissions(self.cli("run"))
        preview = self.cli("clean", "Pair/Join")
        self.assertIn(f"Output {self.diagnostics}: Already removed", preview)
        self.assertIn(f"Output {unused}: Eligible", preview)
        self.interrupt_cleanup("compacted_cleanup_before_intent", 114)
        self.assertFalse(unused.exists())
        self.assertEqual({path: path.read_bytes() for path in work.rglob("*") if path.is_file()}, before)
        self.assertEqual(self.task_attempts(), attempts)
        self.assertNoSubmissions(self.cli("run"))
        for _ in range(2):
            receipt = self.cli("clean", "Pair/Join", "--delete")
            self.assertIn("Retained outputs — 2 already removed, 1 kept", receipt)
            self.assertLessEqual(len(list(metadata.rglob("*"))), count)
        self.assertEqual(history, self.cli("logs", "Pair/Join", "--history", "--details"))
        self.assertNoSubmissions(self.cli("run"))

    def test_interrupt_between_consumed_outputs_then_resume_the_pair(self):
        self.run_complete()
        attempts = self.task_attempts()
        self.interrupt_cleanup("output_intent", 130, owner="Pair/Right", selector="Pair")
        self.assertFalse(self.left.exists())
        self.assertEqual(self.right.read_text(), "extra\n")
        self.assertNoSubmissions(self.cli("run"))
        preview = self.cli("clean", "Pair")
        self.assertIn(f"Output {self.left}: Already removed", preview)
        self.assertIn(f"Output {self.right}: Eligible", preview)
        receipt = self.cli("clean", "Pair", "--delete")
        self.assertIn(f"Output {self.left}: Already removed", receipt)
        self.assertIn(f"Output {self.right}: Removed", receipt)
        self.assertFalse(self.right.exists())
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.task_attempts(), attempts)
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")

    def test_unconfirmed_unlink_cannot_satisfy_completed_readers_until_resumed(self):
        self.run_complete()
        self.interrupt_cleanup("during_removal", 94, owner="Pair/Right")
        self.assertFalse(self.right.exists())
        self.assertIn(f"Output {self.right}: Uncertain", self.cli("clean", "Pair/Right"))
        reader = self.cli("clean", "Pair/Join", "--delete")
        self.assertIn("keep work for retry or repair", reader)
        self.assertIn(f"Output {self.diagnostics}: Kept", reader)
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        refused = self.cli("run", "Pair", success=False)
        self.assertNoSubmissions(refused)
        self.assertIn("output cleanup", refused)
        self.assertIn(f"Output {self.right}: Already removed", self.cli("clean", "Pair/Right", "--delete"))
        self.assertNoSubmissions(self.cli("run", "Pair"))
        self.assertIn(f"Output {self.diagnostics}: Removed", self.cli("clean", "Pair/Join", "--delete"))
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")

    def test_interrupt_after_unlink_can_confirm_removal_without_recomputing(self):
        self.run_complete()
        history = self.cli("logs", "Pair/Join", "--history", "--details")
        self.interrupt_cleanup("during_removal", 94)
        self.assertFalse(self.diagnostics.exists())
        self.assertIn(f"Output {self.diagnostics}: Uncertain", self.cli("clean", "Pair/Join"))
        receipt = self.cli("clean", "Pair/Join", "--delete")
        self.assertIn(f"Output {self.diagnostics}: Already removed", receipt)
        self.assertIn("Removed", receipt)
        self.assertEqual(self.cli("logs", "Pair/Join", "--history", "--details"), history)
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(list(self.summary.parent.iterdir()), [self.summary])

    def test_completed_unlink_can_be_confirmed_after_the_missing_file_becomes_public(self):
        self.run_complete()
        self.interrupt_cleanup("during_removal", 94)
        self.library.write_text(self.library.read_text().replace(
            'source=join.outputs["summary"]', 'source=join.outputs["diagnostics"]'))
        receipt = self.cli("clean", "Pair/Join", "--delete")
        self.assertIn(f"Output {self.diagnostics}: Already removed", receipt)
        self.assertIn(f"Output {self.summary}: Kept", receipt)
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertIn("Submitted 3 jobs", self.run_complete("Pair/Join", "--force"))
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")

    def test_interrupted_intent_never_adopts_an_absence_link_or_recreated_output(self):
        self.run_complete()
        self.interrupt_cleanup("output_intent", 130)
        original = self.work / "saved.txt"
        self.diagnostics.rename(original)
        for scenario in ("missing", "link", "copy"):
            with self.subTest(scenario=scenario):
                if scenario == "link":
                    self.diagnostics.symlink_to(original)
                elif scenario == "copy":
                    self.diagnostics.unlink()
                    shutil.copy2(original, self.diagnostics)
                receipt = self.cli("clean", "Pair/Join", "--delete", success=False)
                self.assertIn(f"Output {self.diagnostics}: Uncertain", receipt)
                self.assertIn("output cleanup", self.cli("run", "Pair/Join", "--force", success=False))
                self.assertEqual(self.diagnostics.is_symlink(), scenario == "link")
                if scenario != "missing":
                    self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
                self.assertEqual(self.summary.read_text(), "hello\nextra\n")
                self.assertEqual(original.read_text(), "12 summary\n")

    def test_interrupted_unverified_rename_cannot_authorize_deleting_changed_bytes(self):
        self.run_complete()
        self.interrupt_cleanup("output_after_rename", 132)
        self.assertFalse(self.diagnostics.exists())
        remaining = self.detached_diagnostics()
        # Probe the same filesystem independently. Native cleanup must still
        # stage directly beside the output when no-replace is available.
        (self.work / "probe").touch()
        with owned_files.directory(self.work) as parent:
            try:
                owned_files.rename_exclusive("probe", "moved", parent, parent)
            except owned_files.ExclusiveRenameUnavailable:
                self.assertEqual(remaining.parent.parent, self.summary.parent)
            else:
                self.assertEqual(remaining.parent, self.summary.parent)
        self.assertEqual(remaining.read_text(), "12 summary\n")
        previous = remaining.stat()
        remaining.write_text("00 changed\n")
        os.utime(remaining, ns=(previous.st_atime_ns, previous.st_mtime_ns))
        refused = self.cli("clean", "Pair/Join", "--delete", success=False)
        self.assertIn(f"Output {self.diagnostics}: Uncertain", refused)
        self.assertNoSubmissions(self.cli("run", "Pair/Join", success=False))
        self.assertEqual(remaining.read_text(), "00 changed\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")

    def test_changed_reader_of_a_cleaned_input_requires_the_actual_file(self):
        source = self.library.read_text()
        self.run_complete()
        for change, options in (("cat {a}", ("--force",)), ("echo revised; cat {a}", ())):
            with self.subTest(change=change):
                before = self.task_attempts()
                self.cli("clean", "Pair/Right", "--delete")
                self.library.write_text(source.replace("cat {a}", change))
                if not options:
                    row, = json.loads(self.cli_result("status", "Pair/Join", "--json").stdout)["tasks"]
                    self.assertEqual(row["next_action"], "run")
                    self.assertEqual(row["reason"]["code"], "definition_requires_refresh")
                preview = self.cli("run", "Pair/Join", *options, "--dry-run", "--details")
                self.assertIn("Pair/Join needs cleaned output Pair/Right.text", preview)
                self.assertIn("Would submit 6 jobs across 2 Tasks", preview)
                self.assertEqual(self.summary.read_text(), "hello\nextra\n")
                self.assertFalse(self.right.exists())
                self.assertIn("Submitted 6 jobs across 2 Tasks", self.run_complete("Pair/Join", *options))
                self.assertEqual(self.right.read_text(), "extra\n")
                self.assertEqual(self.summary.read_text(), "hello\nextra\n")
                after = self.task_attempts()
                self.assertEqual({name for name in after if before[name] != after[name]}, {"Pair/Right", "Pair/Join"})
                self.assertIn("Submitted 2 jobs across 1 Task", self.run_complete("Pair"))

    def test_cleaned_inputs_preserve_logical_identity_and_ordinary_input_checks(self):
        data = self.work / "data.txt"
        data.write_text("first physical representation")
        source = self.library.read_text().replace('    combine = task.target("combine", inputs=task.inputs,', '''
    data = task.logical_input("data", identity="one", files={"part": "data.txt"}, metadata={})
    combine = task.target("combine", inputs=[left, right, data],''')
        self.library.write_text(source)
        self.run_complete()
        attempts = self.task_attempts()
        self.cli("clean", "Pair", "--delete")
        data.rename(self.work / "archive.txt")
        switched = source.replace('"data.txt"', '"archive.txt"')
        self.library.write_text(switched)
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.task_attempts(), attempts)
        self.library.write_text(switched.replace('identity="one"', 'identity="two"'))
        preview = self.cli("run", "Pair/Join", "--dry-run", "--details")
        self.assertIn("logical", preview)
        self.assertIn("Would submit 11 jobs across 4 Tasks", preview)
        self.library.write_text(switched)
        (self.work / "input.txt").write_text("revised\n")
        changed = self.cli("run", "Pair", "--dry-run", "--details")
        self.assertIn("Pair/Join needs cleaned output Pair/Right.text", changed)
        self.assertNoSubmissions(changed)
        self.assertFalse(self.left.exists())
        self.assertFalse(self.right.exists())
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertIn("Submitted 13 jobs across 5 Tasks", self.run_complete("Pair"))
        self.assertEqual(self.summary.read_text(), "revised\nextra\n")

    def add_diagnostic_reader(self):
        self.library.write_text(self.library.read_text().replace('    task.retain("report",', '''
    task.task(Left(join.outputs["diagnostics"]), alias="Late")
    task.retain("report",'''))

    def test_new_reader_of_cleaned_diagnostics_does_not_need_pair_completion(self):
        self.run_complete()
        self.cli("clean", "Pair/Join", "--delete")
        self.add_diagnostic_reader()
        preview = self.cli("run", "Pair/Late", "--dry-run", "--details")
        self.assertIn("Pair/Late needs cleaned output Pair/Join.diagnostics", preview)
        self.assertIn("Would submit 6 jobs across 2 Tasks", preview)
        self.assertFalse(self.diagnostics.exists())
        self.assertIn("Submitted 6 jobs across 2 Tasks", self.run_complete("Pair/Late"))
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertEqual((self.results / "Late/value.txt").read_text(), "12 summary\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertIn("Submitted 2 jobs across 1 Task", self.run_complete("Pair"))

    def test_new_public_alias_restores_left_through_inner_without_restoring_an_unrelated_branch(self):
        source = self.library.read_text().replace('    task.retain("report",', '''
    task.task(Left(source), alias="Audit")
    task.retain("report",''')
        self.library.write_text(source)
        self.run_complete()
        before = self.task_attempts()
        self.cli("clean", "Pair", "--delete")
        audit = self.results / "Audit/value.txt"
        self.assertNoSubmissions(self.cli("run", "Pair/Inner/Left.v1__A__B"))
        self.assertNoSubmissions(self.cli("run"))
        self.library.write_text(source.replace('    task.retain("report",', '''
    task.retain("published", source=inner.outputs["value"])
    task.retain("report",'''))
        preview = self.cli("run", "Pair", "--dry-run", "--details")
        self.assertIn("Pair needs cleaned output Pair/Inner/Left.v1__A__B.text", preview)
        self.assertIn("Pair/Join needs cleaned output Pair/Right.text", preview)
        self.assertIn("Would submit 13 jobs across 5 Tasks", preview)
        for path in (self.left, self.right, self.diagnostics, audit):
            self.assertFalse(path.exists())
        self.assertIn("Submitted 13 jobs across 5 Tasks", self.run_complete("Pair"))
        self.assertEqual(self.left.read_text(), "hello\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertFalse(audit.exists())
        after = self.task_attempts()
        self.assertEqual({name for name in after if before[name] == after[name]}, {"Pair/Audit"})
        self.assertIn(f"Output {self.left}: Kept — exposed to the Workflow", self.cli("clean", "Pair"))
        self.assertNoSubmissions(self.cli("run"))

    def test_unexpected_right_loss_still_uses_repair_after_cleaning_left(self):
        self.run_complete()
        attempts = self.task_attempts()
        self.cli("clean", "Pair/Inner", "--delete")
        self.assertFalse(self.left.exists())
        self.right.unlink()
        preview = self.cli("run", "Pair", "--dry-run")
        self.assertRegex(preview, r"Task Pair/Right\s+Repair\s")
        self.assertRegex(preview, r"Task Pair/Join\s+Defer\s")
        self.assertIn("Submitted 1 job across 1 Task", self.run_complete("Pair"))
        self.assertEqual(self.right.read_text(), "extra\n")
        self.assertFalse(self.left.exists())
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.task_attempts(), attempts)

    def test_join_repairs_a_lost_summary_from_checked_work_after_cleaning_left(self):
        self.run_complete()
        attempts = self.task_attempts()
        self.cli("clean", "Pair/Inner", "--delete")
        self.assertFalse(self.left.exists())
        self.summary.unlink()
        preview = self.cli("run", "Pair", "--dry-run")
        self.assertRegex(preview, r"Task Pair/Join\s+Repair\s")
        self.assertRegex(preview, r"Task Pair\s+Defer\s")
        self.job_fault(crash_after_manifest=True)
        env = self.inject(job_fault="child_4_Pair_4_Join__gwflow_complete")
        self.assertIn("Submitted 1 job across 1 Task", self.cli("-b", "recovery_fixture", "run", "Pair", env=env))
        self.settle()
        self.assertFalse(self.summary.exists())
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.assertIn("Submitted 1 job across 1 Task", self.cli("run", "Pair"))
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertFalse(self.left.exists())
        self.assertEqual(self.task_attempts(), attempts)
        self.assertNoSubmissions(self.cli("run"))

    def test_unrecorded_loss_and_same_metadata_substitution_keep_repair_sources(self):
        self.run_complete()
        original = self.work / "saved.txt"
        self.diagnostics.rename(original)
        for scenario in ("missing", "replacement"):
            with self.subTest(scenario=scenario):
                if scenario == "replacement":
                    self.diagnostics.write_text("00 changed\n")
                    shutil.copystat(original, self.diagnostics)
                receipt = self.cli("clean", "Pair/Join", "--delete")
                self.assertIn("keep work for retry or repair", receipt)
                self.assertIn(f"Output {self.diagnostics}: Kept", receipt)
                self.assertRegex(self.cli("run", "Pair/Join", "--dry-run"), r"Task Pair/Join\s+Repair\s+")
        self.assertEqual(self.diagnostics.read_text(), "00 changed\n")

    def test_interrupted_intent_never_follows_a_fresh_join_or_bypasses_a_late_reader(self):
        self.run_complete()
        prior = self.task_attempts()["Pair/Join"]
        self.interrupt_cleanup("output_intent", 130)
        self.assertIn(f"Output {self.diagnostics}: Eligible", self.cli("clean", "Pair/Join"))
        self.run_complete("Pair/Join", "--force")
        current = self.task_attempts()["Pair/Join"]
        self.assertNotEqual(prior, current)
        receipt = self.cli("clean", "Pair/Join", "--delete")
        self.assertIn(f"Output {self.diagnostics}: Kept — superseded attempt", receipt)
        self.assertIn(f"Output {self.diagnostics}: Kept — Pair", receipt)
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")
        self.run_complete("Pair")
        self.assertIn(f"Output {self.diagnostics}: Eligible", self.cli("clean", "Pair/Join"))
        self.library.write_text(self.library.read_text().replace('    task.retain("report",', '''
    task.task(Left(join.outputs["diagnostics"]), alias="Late")
    task.retain("report",'''))
        self.assertIn(f"Output {self.diagnostics}: Kept — Pair", self.cli("clean", "Pair/Join", "--delete"))
        self.assertIn("Submitted 5 jobs", self.run_complete("Pair"))
        self.assertEqual((self.results / "Late/value.txt").read_text(), "12 summary\n")
        receipt = self.cli("clean", "Pair/Join", "--delete")
        self.assertIn(f"Output {self.diagnostics}: Removed", receipt)
        self.assertFalse(self.diagnostics.exists())
        self.assertEqual(self.task_attempts()["Pair/Join"], current)
        history = self.cli("logs", "Pair/Join", "--history", "--details")
        for attempt in (prior, current):
            self.assertIn(attempt, history)
        self.assertNoSubmissions(self.cli("run"))

    def test_recreated_diagnostics_after_confirmed_deletion_are_never_adopted(self):
        self.run_complete()
        self.cli("clean", "Pair", "--delete")
        self.diagnostics.write_text("recreated")
        repeated = self.cli("clean", "Pair/Join", "--delete", success=False)
        self.assertIn(f"Output {self.diagnostics}: Uncertain", repeated)
        self.assertIn("recreated", repeated)
        self.assertNoSubmissions(self.cli("run", success=False))
        self.assertEqual(self.diagnostics.read_text(), "recreated")

    def test_loss_of_the_entire_result_directory_after_cleanup_requires_a_fresh_join(self):
        self.run_complete()
        original = self.task_attempts()["Pair/Join"]
        self.cli("clean", "Pair/Join", "--delete")
        self.summary.parent.rename(self.work / "displaced")
        self.assertIn("Submitted 3 jobs", self.run_complete("Pair/Join"))
        self.assertNotEqual(self.task_attempts()["Pair/Join"], original)
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.diagnostics.read_text(), "12 summary\n")

    def test_inner_completion_cannot_release_left_until_join_succeeds(self):
        hold, fail, started = self.work / "hold", self.work / "fail", self.work / "started"
        gate = (f"touch {shlex.quote(str(started))}; while test -e {shlex.quote(str(hold))}; "
                f"do sleep .05; done; if test -e {shlex.quote(str(fail))}; then exit 1; fi; ")
        self.library.write_text(self.library.read_text().replace("cat {a}", gate + "cat {a}"))
        hold.touch()
        fail.touch()
        try:
            self.cli("run")
            self.wait_for(started.exists)
            held = self.cli("clean", "Pair/Inner")
            self.assertIn(f"Output {self.left}: Kept — Pair", held)
            self.assertNotIn(str(self.right), held)
            self.assertNotIn("Task Pair/Join\n", held)
            self.assertIn("Removed", self.cli("clean", "Pair/Inner", "--delete"))
            self.assertEqual(self.left.read_text(), "hello\n")
        finally:
            hold.unlink()
        self.settle()
        attempts = self.task_attempts()
        failed = self.cli("clean", "Pair", "--delete")
        for path in (self.left, self.right, self.diagnostics):
            self.assertIn(f"Output {path}: Kept — Pair", failed)
        self.assertIn("keep work for retry", failed)
        self.assertEqual(self.left.read_text(), "hello\n")
        self.assertEqual(self.right.read_text(), "extra\n")
        fail.unlink()
        self.cli("run")
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.task_attempts(), attempts)
        retried = self.cli("clean", "Pair/Inner")
        self.assertIn("work already removed", retried)
        self.assertIn(f"Output {self.left}: Eligible — internal to Pair", retried)

    def test_changed_mapping_needs_new_completion_and_any_public_alias_protects_left(self):
        source = self.library.read_text().replace(
            '    task.retain("value",', '    task.retain("other", source=left.outputs["text"])\n    task.retain("value",')
        self.library.write_text(source)
        self.run_complete()
        remapped = source.replace('source=join.outputs["summary"]', 'source=inner.outputs["value"]')
        self.library.write_text(remapped)
        stale = self.cli("clean", "Pair")
        self.assertIn(f"Output {self.summary}: Kept — Pair", stale)
        self.assertIn("retained mappings", stale)
        self.assertIn("Submitted 2 jobs", self.run_complete())
        preview = self.cli("clean")
        self.assertIn(f"Output {self.left}: Kept — exposed to the Workflow", preview)
        self.assertIn(f"Output {self.summary}: Eligible — internal to Pair", preview)
        protected = self.cli("clean", "Pair/Inner", "--delete")
        self.assertIn(f"Output {self.left}: Kept — exposed to the Workflow", protected)
        self.assertEqual(self.left.read_text(), "hello\n")
        self.library.write_text(remapped.replace("cat {a}", "true; cat {a}"))
        changed = self.cli("clean", "Pair/Right")
        self.assertIn(f"Output {self.right}: Kept — Pair", changed)
        self.assertIn("changed commands", changed)

    def test_selectors_cover_only_owned_subtrees_and_never_adopt_historical_files(self):
        prefix = self.workflow.read_text().split("gwf.task(")[0]
        self.workflow.write_text(prefix + """
for key in ("A", "B"):
    gwf.task(Pair("input.txt"), key=key)
""")
        self.run_complete()
        owner = "Pair__A/Join"
        previous = self.task_attempts()[owner]
        self.library.write_text(self.library.read_text().replace("cat {a}", "true; cat {a}"))
        self.run_complete(owner)
        stale = self.cli("clean", owner)
        self.assertNotIn("Eligible — internal", stale)
        self.run_complete("Pair__A")
        current = self.task_attempts()[owner]
        self.assertNotEqual(current, previous)
        before = self.snapshot()
        preview = self.cli("clean", owner, "Pair__A/J*", owner)
        self.assertEqual(preview.count("Task " + owner + "\n"), 1)
        self.assertNotIn("Pair__A/Inner", preview)
        self.assertNotIn("Pair__A/Right", preview)
        self.assertNotIn("Pair__B", preview)
        self.assertIn(previous, preview)
        self.assertIn(current, preview)
        self.assertEqual(preview.count("Eligible — internal to Pair__A"), 1)
        explicit = self.cli("clean", "--attempt", previous)
        self.assertIn("explicitly selected inactive attempt", explicit)
        self.assertNotIn("Output ", explicit)
        self.assertIn("Cannot combine", self.cli("clean", owner, "--attempt", previous, success=False))
        unmatched = self.cli("clean", "--delete", "Pair__A", "Join", "Pair__b*", success=False)
        for selector in ("Join", "Pair__b*"):
            self.assertIn(repr(selector), unmatched)
        self.assertEqual(self.snapshot(), before)
        self.workflow.write_text(prefix + 'gwf.task(Pair("input.txt"), key="C")\n')
        omitted = self.cli("clean", "Pair__A", "Pair__C/Join")
        self.assertIn("Task Pair__C/Join: no recorded work", omitted)
        self.assertNotIn("Pair__B", omitted)
        self.assertIn("Task Pair__A/Inner/Left.v1__A__B", omitted)
        self.assertIn("Kept — owner no longer declared", omitted)
        self.assertNotIn("Eligible — internal", omitted)
        self.assertEqual(self.snapshot(), before)
        removed = self.cli("clean", "--attempt", previous, "--delete")
        self.assertIn("Removed", removed)
        self.assertNotIn(current, removed)
        for key in ("A", "B"):
            self.assertEqual((self.work / f"results/Pair__{key}/Join/diagnostics.txt").read_text(), "12 summary\n")

    def test_omitting_a_failed_reader_cannot_release_its_input_after_pair_finishes(self):
        source = self.library.read_text()
        fail = self.work / "fail"
        fail.touch()
        sibling = f'    task.task(Left(inner.outputs["value"], trace="test ! -f {shlex.quote(str(fail))}; "), alias="Sibling")\n'
        shared = source.replace("    join =", sibling + "    join =")
        self.library.write_text(shared)
        self.cli("run")
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.library.write_text(source)
        self.cli("run", "Pair")
        self.settle()
        self.cli("wait", "Pair", "--timeout", "10")
        preview, report = self.probe("clean", "Pair/Inner")
        self.assertIn(f"Output {self.left}: Kept — unfinished reader Pair/Sibling", preview)
        self.assertEqual(test_planning_io.path_operations(report, "read", "/Pair+Sibling/current.json"), 1)
        receipt = self.cli("clean", "Pair/Inner", "--delete")
        self.assertIn(f"Output {self.left}: Kept — unfinished reader Pair/Sibling", receipt)
        self.assertEqual(self.left.read_text(), "hello\n")
        fail.unlink()
        self.library.write_text(shared)
        self.cli("run", "Pair")
        self.settle()
        self.assertEqual((self.results / "Sibling/value.txt").read_text(), "hello\n")
        self.assertIn(f"Output {self.left}: Removed", self.cli("clean", "Pair/Inner", "--delete"))
        self.assertNoSubmissions(self.cli("run"))

    def test_omitted_readers_earlier_slurm_submission_protects_only_its_bound_file(self):
        env = self.slurm_environment()
        original = self.workflow.read_text()
        self.workflow.write_text(original.replace("gwf.task(", "pair = gwf.task(") + """
from library import Left
gwf.task(Left(pair.outputs["report"]), alias="Outside")
""")
        self.job_fault(crash_before_execution=True)
        self.cli("-b", "slurm", "run", env={**env, "GWFLOW_TEST_SLURM_JOB_FAULT": "Outside__write"})
        self.settle()
        self.cli("-b", "slurm", "run", env=env)
        self.settle()
        self.assertEqual((self.work / "results/Outside/value.txt").read_text(), "hello\nextra\n")
        previous, current = [job for job in self.submissions() if job["name"].startswith("Outside__write__")]
        self.assertNotEqual(previous["name"], current["name"])
        self.workflow.write_text(original)
        self.library.write_text(self.library.read_text().replace('source=join.outputs["summary"]',
                                                               'source=inner.outputs["value"]'))
        self.assertIn("Submitted 2 jobs", self.cli("run", "Pair", env=env))
        self.settle()
        (self.work / ".gwf/slurm-backend-tracked.json").unlink()
        before = self.snapshot()
        overrides = self.work / "slurm-observations.json"
        for scenario, diagnostic in (
                ({"squeue": {previous["id"]: {"state": "PENDING"}}}, "active"),
                ({"squeue": {previous["id"]: {"state": "RUNNING"}},
                  "sacct": {previous["id"]: {"name": "another-submission"}}}, "unresolved")):
            overrides.write_text(json.dumps(scenario))
            if diagnostic == "active":
                receipt = self.cli("-b", "slurm", "cancel", "Outside", env=env)
                self.assertIn("1 cancellation request accepted", receipt)
            preview = self.cli("clean", "Pair/Join", env=env)
            self.assertIn(f"Output {self.summary}: Kept — {diagnostic} reader Outside", preview)
            self.assertIn(previous["name"], preview)
            self.assertIn(f"Output {self.diagnostics}: Eligible — internal to Pair", preview)
            self.assertEqual(self.snapshot(), before)
        overrides.unlink()
        inactive = self.cli("clean", "Pair/Join", env=env)
        self.assertIn(f"Output {self.summary}: Eligible — internal to Pair", inactive)
        overrides.write_text(json.dumps({"squeue": {previous["id"]: {"state": "PENDING"}}}))
        deleted, calls, batches = test_slurm_identity.recorded_cleanup(
            self, env, "Pair/Join", "--delete", backend="local")
        self.assertEqual(calls, ["squeue", "sacct"] * 6)
        self.assertIn(previous["id"], batches[0])
        self.assertIn(current["id"], batches[0])
        # Only diagnostics is detached. Its rechecks exclude the summary's reader.
        outside = {job["id"] for job in self.submissions() if job["name"].startswith("Outside__")}
        for batch in batches[1:]:
            self.assertTrue(outside.isdisjoint(batch))
        self.assertIn(f"Output {self.summary}: Kept — active reader Outside", deleted)
        self.assertIn(f"Output {self.diagnostics}: Removed", deleted)
        self.assertFalse(self.diagnostics.exists())
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")

    def test_activity_and_failed_completion_override_installed_results(self):
        env = self.slurm_environment()
        self.cli("-b", "slurm", "run", env=env)
        self.finish()
        jobs = self.submissions()
        join = next(job for job in jobs if "__combine__" in job["name"])
        completion = next(job for job in jobs if job["name"].startswith("Pair__gwflow_complete__"))
        overrides = self.work / "slurm-observations.json"
        before = self.snapshot()
        for scenario, reason in (
                ({"squeue": {join["id"]: {"state": "COMPLETING"}}}, "active producer Pair/Join"),
                ({"squeue": {join["id"]: {"state": "RUNNING"}},
                  "sacct": {join["id"]: {"name": "unrelated"}}}, "unresolved producer Pair/Join"),
                ({"sacct": {completion["id"]: {"state": "CANCELLED"}}}, "Pair")):
            overrides.write_text(json.dumps(scenario))
            preview = self.cli("clean", "Pair/Join", env=env)
            self.assertIn(f"Output {self.diagnostics}: Kept — {reason}", preview)
            self.assertEqual(self.snapshot(), before)
            self.assertEqual(self.submissions(), jobs)
        overrides.unlink()
        self.assertIn(f"Output {self.diagnostics}: Eligible", self.cli("clean", "Pair/Join", env=env))

    def test_preview_never_acquires_images_and_cleaned_inputs_cannot_hide_a_changed_image(self):
        self.use_apptainer_fixture()
        self.library.write_text(self.library.read_text().replace(
            'outputs=["summary", "diagnostics"]',
            'outputs=["summary", "diagnostics"], image="docker://example.org/fixture:latest", '
            'stage_as={"one": left, "two": right}'))
        cache = self.work / "images"
        env = dict(os.environ, PATH=str(self.work) + os.pathsep + os.environ["PATH"],
                   GWFLOW_TEST_IMAGE_FIXTURE=str(self.work), GWFLOW_IMAGE_CACHE=str(cache))
        calls = self.work / "calls.jsonl"
        self.assertIn("no recorded work", self.cli("clean", "Pair", env=env))
        self.assertFalse(calls.exists())
        self.assertFalse(cache.exists())
        self.cli("run", env=env)
        self.finish()
        image, = (path for path in cache.rglob("*") if path.is_file() and path.read_bytes() == b"fixture image\n")
        trace = calls.read_bytes()
        installed = {path: path.read_bytes() for path in (self.summary, image)}
        preview = self.cli("clean", "Pair", env=env)
        self.assertIn("--delete also removes eligible Internal Retained outputs", preview)
        self.assertIn(f"Output {self.diagnostics}: Eligible", preview)
        saved = self.work / "saved.sif"
        image.rename(saved)
        before = self.snapshot()
        missing = self.cli("clean", "Pair/Inner", env=env)
        self.assertIn(f"Output {self.left}: Kept — Pair", missing)
        self.assertIn(str(image), missing)
        self.assertEqual(self.snapshot(), before)
        self.assertFalse(image.exists())
        self.assertEqual(calls.read_bytes(), trace)
        saved.rename(image)
        removed = self.cli("clean", "Pair", "--delete", env=env)
        self.assertIn("Removed", removed)
        for path in (self.left, self.right, self.diagnostics):
            self.assertFalse(path.exists())
        self.assertEqual({path: path.read_bytes() for path in installed}, installed)
        self.assertNoSubmissions(self.cli("run", env=env))
        image.write_bytes(b"changed image\n")
        preview = self.cli("run", "Pair/Join", "--dry-run", "--details", env=env)
        self.assertIn("cleaned output", preview)
        self.assertIn("Would submit 11 jobs across 4 Tasks", preview)
        self.assertIn("Submitted 11 jobs across 4 Tasks", self.cli("run", "Pair/Join", env=env))
        self.finish()
        self.assertEqual(self.left.read_text(), "hello\n")
        self.assertEqual(self.right.read_text(), "extra\n")
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")

    def test_only_the_first_private_boundary_must_finish_and_compact(self):
        source = self.library.read_text().replace('    task.retain("value",', '''
    task.task(Left(source), alias="Hidden")
    task.retain("value",''')
        self.library.write_text(source)
        hidden = self.results / "branch/Hidden/value.txt"
        self.run_complete("Pair/Inner")
        inner = self.cli("clean", "Pair/Inner")
        self.assertIn(f"Output {hidden}: Eligible — internal to Pair/Inner", inner)
        self.assertIn(f"Output {self.left}: Kept — Pair has no recorded attempt", inner)
        self.job_fault(compaction_fault="error-during-deletion")
        self.cli("-b", "recovery_fixture", "run", env=self.inject(job_fault="Pair__gwflow_complete"))
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        unfinished = self.cli("clean", "Pair")
        self.assertIn(f"Output {hidden}: Eligible — internal to Pair/Inner", unfinished)
        self.assertIn(f"Output {self.left}: Kept — Pair requires successful Completion", unfinished)
        self.assertIn("record compaction", unfinished)

    def test_damage_and_substituted_result_directory_invalidate_the_boundary(self):
        self.run_complete()
        original = self.summary.parent
        moved = self.results / "saved"
        original.rename(moved)
        shutil.copytree(moved, original)
        substituted = self.cli("clean", "Pair/Join")
        self.assertIn(f"Output {self.diagnostics}: Kept — Pair", substituted)
        original.rename(self.results / "unowned")
        moved.rename(original)
        self.assertIn(f"Output {self.diagnostics}: Eligible", self.cli("clean", "Pair/Join"))
        self.summary.unlink()
        damaged = self.cli("clean", "Pair")
        self.assertNotIn("Eligible — internal", damaged)
        self.assertIn("keep work for retry or repair", damaged)
        self.assertTrue(self.diagnostics.exists())
