"""Selected ordinary children through the installed CLI and local workers."""

import json
import os
import shutil

from support import FIXTURES, LocalBackendTestCase
from terminal_session import TerminalSession


class CompositeExecutionTests(LocalBackendTestCase):
    def configure_workflow(self, keys=("A", "B")):
        shutil.copy(FIXTURES / "composites.py", self.work / "library.py")
        if not (self.work / "second.txt").exists():
            (self.work / "second.txt").write_text("second\n")
        (self.work / "workflow.py").write_text("""
from pathlib import Path
from shlex import quote

from gwflow import CompositeTask, Workflow, task_template
from library import Inner, Join, Left, Right

@task_template
def Pair(source, key):
    def trace(child):
        return f"echo {key}/{child} >> {quote(str(Path('trace.txt').resolve()))}; "

    pair = CompositeTask(inputs=[source, "extra.txt", "missing.txt"])
    left = pair.task(Left(source, trace=trace("Left")))
    right = pair.task(Right("extra.txt", trace=trace("Right")))
    check = f"if test -f {quote(str(Path('fail').resolve()))}; then echo retry; exit 1; fi; echo joined; "
    join = pair.task(Join(left.outputs["text"], right.outputs["text"], trace=trace("Join") + check))
    pair.task(Left("missing.txt"), alias="Broken")
    pair.task(Inner(source, trace=trace("Nested")), result_dir="branch")
    pair.retain("report", source=join.outputs["summary"])
    return pair

gwf = Workflow()
""" + f"for key in {keys!r}:\n" + """
    source = "input.txt" if key == "A" else "second.txt"
    pair = gwf.task(Pair(source, key), key=key, result_dir="shared/" + key)
    gwf.task(Left(pair.outputs["report"]), alias="Outside", key=key)
""")

    def test_join_selects_only_its_two_producers_in_preview_and_execution(self):
        preview = self.cli("run", "Pair__A/Join", "--dry-run", "--details")
        self.assertIn("Would submit 9 jobs across 3 Tasks", preview)
        for child in ("Left", "Right", "Join"):
            self.assertIn(f"Details for Task Pair__A/{child}:", preview)
        self.assertFalse((self.work / "results").exists())
        receipts = self.run_complete("Pair__A/Join")
        self.assertIn("Submitted 9 jobs across 3 Tasks", receipts)
        installed = {str(path.relative_to(self.work / "results")): path.read_text()
                     for path in (self.work / "results").rglob("*.txt")}
        self.assertEqual(installed, {
            "shared/A/Left/value.txt": "hello\n",
            "shared/A/Right/value.txt": "extra\n",
            "shared/A/Join/summary.txt": "hello\nextra\n",
            "shared/A/Join/diagnostics.txt": "12 summary\n",
        })

    def status(self, *selectors):
        result = self.cli_result("status", "--json", "--details", *selectors)
        return {row["name"]: row for row in json.loads(result.stdout)["tasks"]}

    def test_interactive_job_keeps_qualified_owner_and_opens_logs_after_refresh(self):
        join = "Pair__A/Join"
        self.run_complete(join)
        attempt = self.status(join)[join]["attempt_id"]
        session = TerminalSession([self.executable, "status", join, "--details"], cwd=self.work, size=(160, 40))
        self.addCleanup(session.close)
        session.wait_for("3/3")
        # Inspection can also show 3/3 before the Task list accepts keys.
        session.wait_for("Enter Open")
        checkpoint = session.send("jj\r")
        session.wait_for("Observed state:", after=checkpoint)
        session.wait_for(attempt, after=checkpoint, timeout=5)

        (self.work / "input.txt").write_text("new input\n")
        self.run_complete(join)
        replacement = self.status(join)[join]["attempt_id"]
        self.assertNotEqual(attempt, replacement)
        checkpoint = session.send("r")
        session.wait_for(replacement, after=checkpoint)
        checkpoint = session.send("\r")
        session.wait_for("joined", after=checkpoint)
        session.send("q")
        self.assertEqual(session.finish(), 0, session.text)

    def test_selected_child_uses_top_level_input_and_only_its_required_images(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() + """
from gwflow import Task

@task_template
def Container(source):
    task = Task(inputs=[source])
    task.target("compute", inputs=task.inputs, outputs=["value"], image="missing.sif") << "touch value"
    return task

common = gwf.task(Left("input.txt"), alias="Common")
pair = Pair(common.outputs["text"], "C")
pair.task(Container("extra.txt"))
gwf.task(pair, key="C")
""")
        for options in (("--dry-run",), ()):
            error = self.cli("run", "Pair__C/Container", *options, success=False)
            self.assertIn("image unavailable", error)
            self.assertNoSubmissions(error)
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete("Common"))
        receipts = self.run_complete("Pair__C/Join")
        self.assertIn("Submitted 9 jobs across 3 Tasks", receipts)
        self.assertEqual((self.work / "results/Pair__C/Join/summary.txt").read_text(), "hello\nextra\n")

    def test_active_child_protects_results_and_renaming_cannot_transfer_ownership(self):
        workflow = self.work / "workflow.py"
        hold = self.work / "hold"
        hold.touch()
        original = workflow.read_text().replace(
            'check = f"', 'check = f"while test -f {quote(str(Path(\'hold\').resolve()))}; do sleep .05; done; ')
        workflow.write_text(original)
        self.cli("run", "Pair__A/Join")
        installed = self.work / "results/shared/A/Left/value.txt"
        try:
            self.wait_for(lambda: (self.work / "trace.txt").exists() and self.trace()["A/Join"])
            changed = original.replace('trace=trace("Left")', 'trace=trace("Revised")')
            workflow.write_text(changed)
            for options in (("--dry-run",), ()):
                error = self.cli("run", "Pair__A/Left", *options, success=False)
                self.assertIn("Pair__A/Join", error)
                self.assertNoSubmissions(error)
                self.assertEqual(installed.read_text(), "hello\n")
        finally:
            hold.unlink()
        self.finish()
        self.run_complete("Pair__A/Left")
        self.assertEqual(self.trace(), {"A/Left": 1, "A/Right": 1, "A/Join": 1, "A/Revised": 1})
        workflow.write_text(changed.replace("key=key, result_dir", 'alias="Renamed", key=key, result_dir'))
        error = self.cli("run", "Renamed__A/Left", success=False)
        self.assertIn("ownership conflict", error)
        self.assertNoSubmissions(error)
        self.assertEqual(installed.read_text(), "hello\n")

    def test_unmatched_selectors_and_unfinished_boundary_reject_the_entire_run(self):
        self.run_complete("Pair__A/Join")
        unmatched = ("Pair__A/join", "pair__A/*", "Left")
        for options in (("--dry-run",), ()):
            error = self.cli("run", "Pair__B/Join", *unmatched, *options, success=False)
            for selector in unmatched:
                self.assertIn(repr(selector), error)
            self.assertNoSubmissions(error)
        error = self.cli("run", "Pair__B/Join", "Outside__A", success=False)
        self.assertIn("missing.txt", error)
        self.assertNoSubmissions(error)
        self.assertFalse((self.work / "results/Outside__A").exists())
        self.assertFalse((self.work / "results/shared/B").exists())
        self.assertEqual(self.trace(), {"A/Left": 1, "A/Right": 1, "A/Join": 1})

    def test_overlapping_globs_run_repeated_instances_once_and_reuse_after_reordering(self):
        selectors = ("Pair__?/Join", "Pair__A/J*", "Pair__*/*Left.v1__A__B")
        preview = self.cli("run", *selectors, "--dry-run", "--details")
        self.assertIn("Would submit 24 jobs across 8 Tasks", preview)
        receipts = self.run_complete(*selectors, "--details")
        self.assertIn("Submitted 24 jobs across 8 Tasks", receipts)
        names = [f"Pair__{key}/{child}" for key in ("A", "B")
                 for child in ("Left", "Right", "Join", "Inner/Left.v1__A__B")]
        before = self.status(*names)
        self.assertEqual(len({task["attempt_id"] for task in before.values()}), 8)
        jobs = [job for task in before.values() for job in task["jobs"]]
        for field in ("name", "submission_name"):
            self.assertEqual(len({job[field] for job in jobs}), 24)
            for job in jobs:
                self.assertNotIn("/", job[field])
                self.assertIn(job[field], receipts)
        for key, text in (("A", "hello\n"), ("B", "second\n")):
            results = self.work / "results/shared" / key
            self.assertEqual((results / "Join/summary.txt").read_text(), text + "extra\n")
            self.assertEqual((results / "branch/outputs/left/value.txt").read_text(), text)
        self.configure_workflow(keys=("B", "A"))
        self.assertNoSubmissions(self.cli("run", *selectors))
        after = self.status(*names)
        self.assertEqual({name: row["attempt_id"] for name, row in before.items()},
                         {name: row["attempt_id"] for name, row in after.items()})
        self.assertEqual(self.trace(), {f"{key}/{task}": 1 for key in ("A", "B")
                                        for task in ("Left", "Right", "Join", "Nested")})

        (self.work / "second.txt").write_text("changed\n")
        receipts = self.run_complete("Pair__B/Join")
        self.assertIn("Submitted 6 jobs across 2 Tasks", receipts)
        refreshed = self.status(*names)
        self.assertEqual({name for name in names if refreshed[name]["attempt_id"] != after[name]["attempt_id"]},
                         {"Pair__B/Left", "Pair__B/Join"})
        results = self.work / "results/shared"
        self.assertEqual((results / "B/Join/summary.txt").read_text(), "changed\nextra\n")
        self.assertEqual((results / "B/branch/outputs/left/value.txt").read_text(), "second\n")
        self.assertEqual((results / "A/Join/summary.txt").read_text(), "hello\nextra\n")

    def test_child_job_collisions_reject_the_whole_workflow_in_either_order(self):
        child = "Pair__A/Left"
        row = self.status(child)[child]
        public, = [job["name"] for job in row["jobs"] if job["name"].endswith("__write")]
        workflow = self.work / "workflow.py"
        original = workflow.read_text()
        for alias in (public, public.removesuffix("__write")):
            declaration = f'gwf.task(Left("input.txt"), alias={alias!r})\n'
            for body in (original + declaration, original.replace("for key in", declaration + "for key in")):
                with self.subTest(alias=alias, first=body.endswith(declaration)):
                    workflow.write_text(body)
                    error = self.cli("run", "Pair__B/Right", "--dry-run", success=False)
                    self.assertIn("collides", error)
                    self.assertIn(child, error)
                    self.assertIn(alias, error)
                    self.assertNoSubmissions(error)

    def test_new_public_name_cannot_overwrite_a_recorded_submission_log(self):
        join = "Pair__A/Join"
        self.run_complete(join)
        row = self.status(join)[join]
        job, = [job for job in row["jobs"] if job["name"].endswith("__combine")]
        submission = job["submission_name"]
        local = "combine" + submission.removeprefix(job["name"])
        library = self.work / "library.py"
        library.write_text(library.read_text().replace('target("combine",', f'target("{local}",'))
        # Another store can share this scheduler and its log directory.
        other = self.work / "other"
        other.mkdir()
        for path in ("input.txt", "extra.txt"):
            shutil.copy(self.work / path, other)
        source = (self.work / "workflow.py").read_text()
        (self.work / "other.py").write_text(source.replace("Workflow()", 'Workflow(working_dir="other")'))
        for entry in ("workflow.py", "other.py"):
            for options in (("--dry-run",), ()):
                error = self.cli("--file", entry, "run", join, *options, success=False)
                self.assertIn("collides", error)
                self.assertIn(submission, error)
                self.assertNoSubmissions(error)
        self.assertFalse((other / "work").exists())
        self.assertIn("joined", self.cli("logs", submission, "--no-pager"))
        self.assertEqual(self.status(join)[join]["attempt_id"], row["attempt_id"])

    def test_selected_job_length_checks_include_every_qualified_component(self):
        long_key = "x" * (os.pathconf(self.work, "PC_NAME_MAX") - 100)
        with (self.work / "workflow.py").open("a") as workflow:
            workflow.write(f'gwf.task(Pair("input.txt", "long"), key={long_key!r}, result_dir="other")\n')
        self.cli("run", "Pair__A/Left", "--dry-run")
        for options in (("--dry-run",), ()):
            error = self.cli("run", "Pair__A/Left", f"Pair__{long_key}/Left", *options, success=False)
            self.assertIn("log filename", error)
            self.assertIn(long_key, error)
            self.assertNoSubmissions(error)
        self.assertFalse((self.work / "work").exists())

    def test_retry_reuses_both_producers_and_keeps_the_failed_submission_log(self):
        join = "Pair__A/Join"
        selectors = ("Pair__A/Left", "Pair__A/Right", join)
        marker = self.work / "fail"
        marker.touch()
        self.cli("run", join)
        self.settle()
        before = self.status(*selectors)
        self.assertEqual(before[join]["next_action"], "retry")
        failed, = [job for job in before[join]["jobs"] if job["name"].endswith("__combine")]
        self.assertEqual(failed["state"], "failed")
        public, submission = failed["name"], failed["submission_name"]
        for job in (public, submission):
            self.assertNotIn("/", job)
            self.assertIn("retry", self.cli("logs", job, "--no-pager"))
        marker.unlink()
        self.assertIn("Submitted 2 jobs across 1 Task", self.cli("run", join, "--details"))
        self.settle()
        after = self.status(*selectors)
        for name in selectors:
            self.assertEqual(before[name]["attempt_id"], after[name]["attempt_id"])
            self.assertEqual(after[name]["next_action"], "reuse")
        self.assertEqual(self.trace(), {"A/Left": 1, "A/Right": 1, "A/Join": 2})
        self.assertIn("joined", self.cli("logs", public, "--no-pager"))
        self.assertIn("retry", self.cli("logs", submission, "--no-pager"))
        history = self.cli("logs", join, "--history", "--details")
        self.assertIn(submission, history)
        self.assertIn(f"{public}: failed (historical)", history)
        self.assertNotIn("no longer declared", history)
        inactive = self.cli("cancel", join, "--dry-run", "--details")
        self.assertIn(submission, inactive)
        self.assertNotIn("no longer declared", inactive)
        self.assertIn("run Pair__A/Join --dry-run", self.cli("recover", join))
