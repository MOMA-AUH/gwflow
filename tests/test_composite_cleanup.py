"""Per-output cleanup previews through installed commands and managed workers."""

import json
import os
import shlex
import shutil

from gwf.backends.local import Client, get_socket_path

import test_cleanup
import test_exposed_outputs
import test_managed_recovery
import test_slurm_identity
from support import FIXTURES, LocalBackendTestCase


class CompositeCleanupTests(LocalBackendTestCase):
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
                ("Pair/Inner/Left.v1__A__B", self.left, "Eligible — internal to Pair"),
                ("Pair/Right", self.right, "Eligible — internal to Pair"),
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
        failed = self.cli("clean", "Pair")
        for path in (self.left, self.right, self.diagnostics):
            self.assertIn(f"Output {path}: Kept — Pair", failed)
        self.assertIn("keep work for retry", failed)
        fail.unlink()
        self.cli("run")
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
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

    def test_preview_never_acquires_images_and_delete_preserves_all_installed_outputs(self):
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
        installed = {path: path.read_bytes() for path in (self.left, self.right, self.summary, self.diagnostics)}
        preview = self.cli("clean", "Pair", env=env)
        self.assertIn("Output eligibility is preview only", preview)
        self.assertIn(f"Output {self.diagnostics}: Eligible", preview)
        removed = self.cli("clean", "Pair", "--delete", env=env)
        self.assertIn("Removed", removed)
        self.assertEqual({path: path.read_bytes() for path in installed}, installed)
        self.assertNoSubmissions(self.cli("run", env=env))
        image.unlink()
        before = self.snapshot()
        missing = self.cli("clean", "Pair/Inner", env=env)
        self.assertIn(f"Output {self.left}: Kept — Pair", missing)
        self.assertIn(str(image), missing)
        self.assertEqual(self.snapshot(), before)
        self.assertFalse(image.exists())
        self.assertEqual(calls.read_bytes(), trace)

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
