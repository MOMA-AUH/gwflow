"""Checked composite Completion through installed commands and local workers."""

import json
import re
import shutil

import test_managed_recovery
from support import FIXTURES, LocalBackendTestCase


class CompositeCompletionTests(LocalBackendTestCase):
    inject = test_managed_recovery.ManagedCoordinationTests.inject

    def configure_workflow(self):
        shutil.copy(FIXTURES / "composites.py", self.work / "library.py")
        (self.work / "workflow.py").write_text("""
from pathlib import Path
from shlex import quote

from gwflow import CompositeTask, Workflow, task_template
from library import Inner, Left, Right, Join

def trace(child):
    return f"echo {child} >> {quote(str(Path('trace.txt').resolve()))}; "

@task_template
def Pair(source):
    pair = CompositeTask(inputs=[source, "extra.txt"])
    left = pair.task(Left(source, trace=trace("Left")))
    right = pair.task(Right("extra.txt", trace=trace("Right")))
    join = pair.task(Join(left.outputs["text"], right.outputs["text"], trace=trace("Join")))
    pair.retain("report", source=join.outputs["summary"])
    return pair

gwf = Workflow()
gwf.task(Pair("input.txt"))
""")
        self.summary = self.work / "results/Pair/Join/summary.txt"

    def test_select_pair_complete_and_reuse_with_no_additional_results(self):
        preview = self.cli("run", "Pair", "--dry-run", "--details")
        self.assertIn("Would submit 11 jobs across 4 Tasks", preview)
        self.assertIn("Task Pair depends on Pair/Join, Pair/Left, Pair/Right", preview)
        self.assertIn("Pair.report <- Pair/Join.summary", preview)
        self.assertFalse((self.work / "results").exists())
        self.assertIn("Submitted 11 jobs across 4 Tasks", self.run_complete("Pair"))
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual({str(path.relative_to(self.work / "results")) for path in
                          (self.work / "results").rglob("*") if path.is_file() or path.is_symlink()},
                         {"Pair/Left/value.txt", "Pair/Right/value.txt",
                          "Pair/Join/summary.txt", "Pair/Join/diagnostics.txt"})
        before = self.task_attempts()
        self.assertEqual(set(before), {"Pair", "Pair/Left", "Pair/Right", "Pair/Join"})
        self.assertEqual(len(set(before.values())), 4)
        self.assertIn("Would submit 0 jobs", self.cli("run", "Pair", "--dry-run"))
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.task_attempts(), before)
        self.assertEqual(self.trace(), {"Left": 1, "Right": 1, "Join": 1})

    def add_child(self, declaration):
        workflow = self.work / "workflow.py"
        source = workflow.read_text()
        marker = "    pair.retain"
        self.assertEqual(source.count(marker), 1)
        workflow.write_text(source.replace(marker, declaration + "\n" + marker))

    def test_unexposed_child_can_fail_after_join_and_retry_in_the_same_attempts(self):
        self.add_child("""
    hold = quote(str(Path('hold').resolve()))
    fail = quote(str(Path('fail').resolve()))
    check = f"while test -e {hold}; do sleep .05; done; if test -e {fail}; then exit 1; fi; "
    pair.task(Left(source, trace=trace("Audit") + check), alias="Audit")""")
        hold, fail = self.work / "hold", self.work / "fail"
        hold.touch()
        fail.touch()
        try:
            self.cli("run")
            self.wait_for(lambda: self.summary.exists() and self.trace()["Audit"])
            self.assertEqual(self.summary.read_text(), "hello\nextra\n")
            before = self.task_attempts()
            self.assertIn("queued", self.cli("logs", "Pair", "--details"))
        finally:
            hold.unlink()
        self.settle()
        fail.unlink()
        self.assertIn("Would submit 4 jobs across 2 Tasks", self.cli("run", "Pair", "--dry-run"))
        self.assertIn("Submitted 4 jobs across 2 Tasks", self.cli("run", "Pair"))
        self.settle()
        self.assertEqual(self.task_attempts(), before)
        self.assertIn("Would submit 0 jobs", self.cli("run", "--dry-run"))
        self.assertEqual(self.trace(), {"Left": 1, "Right": 1, "Join": 1, "Audit": 2})

    def interrupt_job(self, job, **options):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps(options))
        self.cli("-b", "recovery_fixture", "run", "Pair", env=self.inject(job_fault=job))
        self.settle()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")

    def test_interrupted_pair_completion_retries_only_the_finisher(self):
        self.interrupt_job("Pair__gwflow_complete", crash_before_completion=True)
        before = self.task_attempts()
        self.assertIn("Would submit 1 job across 1 Task", self.cli("run", "--dry-run"))
        self.assertIn("Submitted 1 job across 1 Task", self.cli("run"))
        self.settle()
        self.assertEqual(self.task_attempts(), before)
        self.assertNoSubmissions(self.cli("run", "Pair"))
        self.assertEqual(self.trace(), {"Left": 1, "Right": 1, "Join": 1})

    def test_rejected_preparation_retry_can_resume_after_a_cancelled_finisher(self):
        self.interrupt_job("Pair__gwflow_prepare", crash_before_execution=True)
        before = self.task_attempts()
        rejected = self.cli("-b", "recovery_fixture", "run", "Pair",
                            env=self.inject(reject_before_admission=True), success=False)
        self.assertNoSubmissions(rejected)
        self.assertIn("Would submit 2 jobs across 1 Task", self.cli("run", "Pair", "--dry-run"))
        self.assertIn("Submitted 2 jobs across 1 Task", self.cli("run", "Pair"))
        self.settle()
        self.assertEqual(self.task_attempts(), before)
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.trace(), {"Left": 1, "Right": 1, "Join": 1})

    def test_child_repair_restores_validity_without_replacing_pair(self):
        self.run_complete()
        before = self.task_attempts()
        self.summary.unlink()
        preview = self.cli("run", "Pair", "--dry-run")
        self.assertRegex(preview, r"Task Pair/Join\s+Repair\s")
        self.assertRegex(preview, r"Task Pair\s+Defer\s")
        self.assertIn("Submitted 1 job across 1 Task", self.run_complete("Pair"))
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        self.assertEqual(self.task_attempts(), before)
        self.assertNoSubmissions(self.cli("run", "Pair"))
        self.assertEqual(self.trace(), {"Left": 1, "Right": 1, "Join": 1})

    def test_unfinished_compaction_on_an_unexposed_nested_branch_blocks_its_parent(self):
        self.add_child('    pair.task(Inner(source, trace=trace("Nested")))')
        self.interrupt_job("child_4_Pair_5_Inner__gwflow_complete", compaction_fault="after-consolidating")
        before = self.task_attempts()
        preview = self.cli("run", "Pair", "--dry-run", "--details")
        self.assertIn("record compaction unfinished", preview)
        self.assertIn("Would submit 3 jobs across 2 Tasks", preview)
        self.assertIn("Submitted 3 jobs across 2 Tasks", self.cli("run", "Pair"))
        self.settle()
        self.assertEqual(self.task_attempts(), before)
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.trace(), {"Left": 1, "Right": 1, "Join": 1, "Nested": 1})

    def test_pair_requires_its_own_successful_compaction(self):
        self.interrupt_job("Pair__gwflow_complete", compaction_fault="error-during-deletion")
        before = self.task_attempts()
        self.assertIn("record compaction unfinished", self.cli("run", "Pair", "--dry-run", "--details"))
        self.assertIn("Submitted 1 job across 1 Task", self.cli("run"))
        self.settle()
        self.assertEqual(self.task_attempts(), before)
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.trace(), {"Left": 1, "Right": 1, "Join": 1})

    def assert_replaced(self, before, *names):
        after = self.task_attempts()
        self.assertEqual({name for name in after if after[name] != before.get(name)}, set(names))
        return after

    def attempts(self):
        rows = json.loads(self.cli_result("status", "--json", "*").stdout)["tasks"]
        return {row["name"]: row["attempt_id"] for row in rows}

    def completed_pair(self, *, clean):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("gwf.task(Pair", "pair = gwf.task(Pair") + """
gwf.task(Left(pair.outputs["report"], trace=trace("Outside")), alias="Outside")
""")
        self.assertIn("Submitted 14 jobs across 5 Tasks", self.run_complete())
        before = self.attempts()
        self.assertEqual(self.summary.read_text(), "hello\nextra\n")
        if clean:
            self.cli("clean", "Pair", "--delete")
            for name in ("Left/value.txt", "Right/value.txt", "Join/diagnostics.txt"):
                self.assertFalse((self.work / "results/Pair" / name).exists())
        return before

    def assert_recomputation(self, before, children, expected, *, original="hello\nextra\n"):
        refreshed = {"Pair/" + child for child in children}
        if children:
            refreshed.update({"Pair", "Outside"})
        preview = self.cli("run", "--dry-run", "--details")
        for name in before:
            action = "Run" if name in refreshed else "Reuse"
            self.assertRegex(preview, rf"Task {name}\s+{action}\s")
        self.assertEqual(self.attempts(), before)
        self.assertEqual(self.summary.read_text(), original)
        if children:
            removal = re.search(r"Would remove previous retained results for Tasks: (.+?) when ", preview)
            self.assertIsNotNone(removal, preview)
            self.assertCountEqual(removal.group(1).split(", "), refreshed - {"Pair"})
            self.assertIn("producer Pair will start a fresh attempt", preview)
        else:
            self.assertNotIn("Would remove", preview)
        count = {0: "0 jobs", 1: "8 jobs across 3 Tasks", 2: "11 jobs across 4 Tasks",
                 3: "14 jobs across 5 Tasks"}[len(children)]
        self.assertIn("Would submit " + count, preview)
        receipt = self.run_complete()
        if children:
            self.assertIn("Submitted " + count, receipt)
        else:
            self.assertNoSubmissions(receipt)
        self.assertEqual(self.summary.read_text(), expected)
        self.assertEqual((self.work / "results/Outside/value.txt").read_text(), expected)
        after = self.attempts()
        self.assertEqual({name for name in after if after[name] != before[name]}, refreshed)
        self.assertEqual(self.trace(), {name.split("/")[-1]: 2 if name in refreshed else 1
                                        for name in before if name != "Pair"})
        self.assertNoSubmissions(self.cli("run"))
        return preview

    def test_unchanged_pair_and_outside_reuse_all_attempts(self):
        self.assert_recomputation(self.completed_pair(clean=False), set(), "hello\nextra\n")

    def test_unchanged_pair_and_outside_leave_cleaned_files_absent(self):
        self.assert_recomputation(self.completed_pair(clean=True), set(), "hello\nextra\n")
        for name in ("Left/value.txt", "Right/value.txt", "Join/diagnostics.txt"):
            self.assertFalse((self.work / "results/Pair" / name).exists())

    def change_join_command(self):
        library = self.work / "library.py"
        library.write_text(library.read_text().replace("cat {a} {b}", "cat {b} {a}"))

    def test_only_join_recomputes_after_its_command_changes(self):
        before = self.completed_pair(clean=False)
        self.change_join_command()
        self.assertIn("changed commands", self.assert_recomputation(before, {"Join"}, "extra\nhello\n"))

    def test_changed_join_command_regenerates_both_cleaned_inputs(self):
        before = self.completed_pair(clean=True)
        self.change_join_command()
        preview = self.assert_recomputation(before, {"Left", "Right", "Join"}, "extra\nhello\n")
        for owner in ("Left", "Right"):
            self.assertIn(f"Pair/Join needs cleaned output Pair/{owner}.text", preview)
        self.assertIn("changed commands", preview)

    def change_join_image(self, *, clean):
        self.use_apptainer_fixture()
        library = self.work / "library.py"
        library.write_text(library.read_text().replace(
            'outputs=["summary", "diagnostics"]',
            'outputs=["summary", "diagnostics"], image="tool.sif", stage_as={"one": left, "two": right}'))
        image = self.work / "tool.sif"
        image.write_text("first\n")
        before = self.completed_pair(clean=clean)
        image.write_text("updated\n")
        return before

    def test_only_join_recomputes_after_its_image_changes(self):
        preview = self.assert_recomputation(self.change_join_image(clean=False), {"Join"}, "hello\nextra\n")
        self.assertIn("tool.sif", preview)

    def test_changed_join_image_regenerates_both_cleaned_inputs(self):
        preview = self.assert_recomputation(self.change_join_image(clean=True), {"Left", "Right", "Join"}, "hello\nextra\n")
        self.assertIn("tool.sif", preview)

    def test_left_and_join_recompute_after_left_input_changes(self):
        before = self.completed_pair(clean=False)
        (self.work / "input.txt").write_text("new left\n")
        self.assert_recomputation(before, {"Left", "Join"}, "new left\nextra\n")

    def test_changed_left_input_also_regenerates_right_after_cleanup(self):
        before = self.completed_pair(clean=True)
        (self.work / "input.txt").write_text("new left\n")
        preview = self.assert_recomputation(before, {"Left", "Right", "Join"}, "new left\nextra\n")
        self.assertIn("Pair/Join needs cleaned output Pair/Right.text", preview)

    def test_damaged_report_after_work_disposal_requires_both_cleaned_inputs(self):
        before = self.completed_pair(clean=True)
        self.summary.write_text("damaged")
        preview = self.assert_recomputation(before, {"Left", "Right", "Join"}, "hello\nextra\n", original="damaged")
        self.assertIn("retained metadata changed", preview)
        self.assertEqual((self.summary.parent / "diagnostics.txt").read_text(), "12 summary\n")

    def cleaned_shared_left(self):
        # Audit sorts before Join. Pin the timestamp so even identical
        # installed metadata cannot stand in for the bound attempt.
        self.add_child('    pair.task(Left(left.outputs["text"], trace=trace("Audit")), alias="Audit")')
        library = self.work / "library.py"
        library.write_text(library.read_text().replace("cat {source} > text", "cat {source} > text; touch -t 200001010101 text"))
        self.run_complete()
        before = self.attempts()
        self.left = self.work / "results/Pair/Left/value.txt"
        self.timestamp = self.left.stat().st_mtime_ns
        self.cli("clean", "Pair/Left", "--delete")
        self.assertNoSubmissions(self.cli("run"))
        self.assertFalse(self.left.exists())
        return before

    def test_forced_join_regenerates_cleaned_left_without_running_audit(self):
        before = self.cleaned_shared_left()
        self.assert_join_before_audit(before, "--force")

    def test_selected_join_leaves_audit_to_notice_left_replacement_on_its_next_selection(self):
        before = self.cleaned_shared_left()
        self.change_join_command()
        self.assert_join_before_audit(before)

    def assert_join_before_audit(self, before, *options):
        preview = self.cli("run", "Pair/Join", *options, "--dry-run")
        self.assertIn("Pair/Join needs cleaned output Pair/Left.text", preview)
        self.assertIn("Execution scope: 3 Tasks", preview)
        self.assertIn("Would submit 6 jobs across 2 Tasks", preview)
        self.assertEqual(self.attempts(), before)
        self.assertFalse(self.left.exists())
        self.assertIn("Submitted 6 jobs across 2 Tasks", self.run_complete("Pair/Join", *options))
        self.assert_replaced(before, "Pair/Left", "Pair/Join")
        self.assertEqual(self.left.stat().st_mtime_ns, self.timestamp)
        self.assertEqual(self.trace(), {"Left": 2, "Right": 1, "Join": 2, "Audit": 1})
        preview = self.cli("run", "Pair/Audit", "--dry-run", "--details")
        self.assertIn(before["Pair/Left"], preview)
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete("Pair/Audit"))
        self.assert_replaced(before, "Pair/Left", "Pair/Join", "Pair/Audit")
        self.assertEqual(self.trace(), {"Left": 2, "Right": 1, "Join": 2, "Audit": 2})

    def test_selected_audit_and_join_share_one_replacement_of_left(self):
        before = self.cleaned_shared_left()
        self.change_join_command()
        selectors = ("Pair/Audit", "Pair/Join")
        preview = self.cli("run", *selectors, "--dry-run", "--details")
        self.assertRegex(preview, r"Task Pair/Audit\s+Run\s+producer Pair/Left will start a fresh attempt")
        self.assertIn("Would submit 9 jobs across 3 Tasks", preview)
        self.assertIn("Submitted 9 jobs across 3 Tasks", self.run_complete(*selectors))
        self.assert_replaced(before, *selectors, "Pair/Left")
        self.assertEqual(self.left.stat().st_mtime_ns, self.timestamp)
        self.assertEqual(self.summary.read_text(), "extra\nhello\n")
        self.assertEqual((self.work / "results/Pair/Audit/value.txt").read_text(), "hello\n")
        self.assertEqual(self.trace(), {"Left": 2, "Right": 1, "Join": 2, "Audit": 2})
        self.assertNoSubmissions(self.cli("run", *selectors))

    def test_isolated_refresh_invalidates_only_the_enclosing_attempts(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().split("gwf = Workflow()")[0].replace(
            "def Pair(source):", 'def Pair(source, revision=""):').replace(
            'trace=trace("Join")', 'trace=trace("Join") + revision') + """
@task_template
def Bundle(source, key):
    task = CompositeTask(inputs=[source, "extra.txt"])
    revision = "" if key == "A" else "true; "
    pair = task.task(Pair(source, revision))
    task.retain("result", source=pair.outputs["report"])
    return task

gwf = Workflow()
common = gwf.task(Left("input.txt", trace=trace("Common")), alias="Common")
for key in ("A", "B"):
    gwf.task(Bundle(common.outputs["text"], key), key=key)
""")
        outer, nested, join = "Bundle__A", "Bundle__A/Pair", "Bundle__A/Pair/Join"
        self.assertIn("Submitted 14 jobs across 5 Tasks", self.run_complete(nested))
        self.assertIn("not allocated", self.task_attempts()[outer])
        self.assertFalse((self.work / "results/Bundle__B").exists())
        self.assertIn("Submitted 15 jobs across 6 Tasks", self.run_complete())
        before = self.task_attempts()
        self.assertEqual(len(set(before.values())), 11)
        workflow.write_text(workflow.read_text().replace('("A", "B")', '("B", "A")'))
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.task_attempts(), before)
        workflow.write_text(workflow.read_text().replace('revision = ""', 'revision = "echo updated; "'))
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete(join))
        isolated = self.assert_replaced(before, join)
        preview = self.cli("run", outer, "--dry-run", "--details")
        self.assertIn("Would submit 4 jobs across 2 Tasks", preview)
        self.assertIn(before[join], preview)
        self.assertIn("Submitted 4 jobs across 2 Tasks", self.run_complete(outer))
        self.assert_replaced(isolated, outer, nested)
        for key in ("A", "B"):
            self.assertEqual((self.work / f"results/Bundle__{key}/Pair/Join/summary.txt").read_text(),
                             "hello\nextra\n")
        self.assertEqual(self.trace(), {"Common": 1, "Left": 2, "Right": 2, "Join": 3})
        self.assertNoSubmissions(self.cli("run"))

    def test_new_child_changed_mapping_and_parent_only_input_invalidate_pair(self):
        self.run_complete()
        before = self.task_attempts()
        workflow = self.work / "workflow.py"
        self.add_child('    pair.task(Left(source, trace=trace("Audit")), alias="Audit")')
        preview = self.cli("run", "Pair", "--dry-run", "--details")
        self.assertIn("child membership", preview)
        self.assertIn("Would submit 5 jobs across 2 Tasks", preview)
        self.assertIn("Submitted 5 jobs across 2 Tasks", self.run_complete("Pair"))
        before = self.assert_replaced(before, "Pair", "Pair/Audit")
        workflow.write_text(workflow.read_text().replace('join.outputs["summary"]', 'join.outputs["diagnostics"]'))
        self.assertIn("Submitted 2 jobs across 1 Task", self.run_complete("Pair"))
        before = self.assert_replaced(before, "Pair")
        control = self.work / "control.txt"
        control.write_text("first\n")
        workflow.write_text(workflow.read_text().replace('inputs=[source,', 'inputs=[source, "control.txt",'))
        self.assertIn("Submitted 2 jobs across 1 Task", self.run_complete("Pair"))
        before = self.assert_replaced(before, "Pair")
        control.write_text("changed\n")
        self.assertIn("Submitted 2 jobs across 1 Task", self.run_complete("Pair"))
        self.assert_replaced(before, "Pair")
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.trace(), {"Left": 1, "Right": 1, "Join": 1, "Audit": 1})
