"""Recursive Task authoring through the public package and installed CLI."""

import os
import shutil
import unittest

from gwf.exceptions import WorkflowError
from gwflow import CompositeTask, Task, Workflow

from fixtures.composites import Inner, Left
from support import FIXTURES, LocalBackendTestCase


class CompositeFactoryTests(unittest.TestCase):
    def test_registration_snapshots_outputs_at_both_levels(self):
        workflow = Workflow(working_dir=".")
        definition = Inner("input.txt")
        first = workflow.task(definition, key="1")
        extra = definition.task(Left("input.txt"), alias="Extra", key="1")
        definition.retain("other", source=extra.outputs["text"])
        second = workflow.task(definition, alias="Second.v1", key="A__B")
        self.assertIs(type(first), type(extra))
        self.assertEqual(list(first.outputs), ["value"])
        self.assertEqual(first.outputs["value"].task_name, "Inner__1")
        self.assertEqual(second.outputs["other"].task_name, "Second.v1__A__B")
        self.assertEqual(extra.outputs["text"].task_name, "Extra__1")

    def test_only_immediate_child_outputs_can_be_exposed_once_per_public_name(self):
        inner = Inner("input.txt")
        child = inner.task(Left("input.txt"))
        with self.assertRaisesRegex(WorkflowError, "collides"):
            inner.task(Left("extra.txt"))
        for field in ("key", "alias", "result_dir"):
            with self.subTest(field=field), self.assertRaises(WorkflowError):
                inner.task(Left("extra.txt"), **{field: "/outside"})
        with self.assertRaisesRegex(WorkflowError, "Duplicate"):
            inner.retain("value", source=child.outputs["text"])
        with self.assertRaises(TypeError):
            inner.retain("other", source=child.outputs["text"], path="copy")
        parent = CompositeTask(inputs=["input.txt"])
        parent.task(inner)
        with self.assertRaisesRegex(WorkflowError, "immediate child"):
            parent.retain("leak", source=child.outputs["text"])
        with self.assertRaises(AttributeError):
            parent.target("illegal", inputs=[], outputs=["out"])
        with self.assertRaises(AttributeError):
            Task(inputs=[]).task(inner)

    def test_only_producers_claim_destinations_and_conflicts_are_atomic(self):
        for path in ("shared/outputs/left", "shared/outputs", "shared/outputs/left/subdir"):
            with self.subTest(path=path):
                workflow = Workflow(working_dir=".")
                workflow.task(Left("input.txt"), result_dir=path)
                with self.assertRaisesRegex(WorkflowError, "destination collision"):
                    workflow.task(Inner("input.txt"), result_dir="shared")
                workflow.task(Inner("input.txt"), result_dir="shared/other")
                workflow.task(Left("input.txt"), alias="Sibling", result_dir="shared/sibling")


class CompositePreviewTests(LocalBackendTestCase):
    def configure_workflow(self, library="library", prefix="shared", reverse=False):
        shutil.copy(FIXTURES / "composites.py", self.work / (library + ".py"))
        (self.work / "workflow.py").write_text(f"""
from gwflow import Workflow
from {library} import Left, Pair

gwf = Workflow()
common = gwf.task(Left("input.txt"), alias="Common")
pair = Pair(common.outputs["text"])
for key in {("B", "A") if reverse else ("A", "B")}:
    handle = gwf.task(pair, key=key, result_dir={prefix!r} + "/" + key)
    gwf.task(Left(handle.outputs["report"]), alias="Outside", key=key)
""")

    def test_preview_names_dependencies_and_result_paths_are_instance_local(self):
        for prefix in ("shared", "relocated"):
            if prefix == "relocated":
                self.configure_workflow("moved", prefix, reverse=True)
            preview = self.cli("run", "--dry-run")
            for key in ("A", "B"):
                pair = "Pair__" + key
                left = pair + "/Inner/Left.v1__A__B"
                self.assertIn(f"Task {left} depends on Common", preview)
                self.assertIn(f"Task {pair}/Join depends on {pair}/Inner, {pair}/Right", preview)
                self.assertIn(f"{pair}/Inner.value <- {left}.text", preview)
                self.assertIn(f"{pair}.report <- {pair}/Join.summary", preview)
                self.assertIn(f"Task Outside__{key} depends on {pair}", preview)
                self.assertIn(f"{prefix}/{key}/branch/outputs/left/value.txt", preview)
            self.assertFalse((self.work / "results").exists())
            self.assertFalse((self.work / "work").exists())
            self.assertNoSubmissions(preview)

    def assert_rejected_before_selection(self, reason):
        for options in (("--dry-run",), ()):
            error = self.cli("run", "Common", *options, success=False)
            self.assertIn(reason, error)
            self.assertNoSubmissions(error)
        self.assertFalse((self.work / "results").exists())
        self.assertFalse((self.work / "work").exists())

    def test_selected_run_rejects_managed_paths_even_through_missing_files_or_symlinks(self):
        (self.work / "private").symlink_to("results/shared/A/Join")
        workflow = self.work / "workflow.py"
        valid = workflow.read_text()
        for path in ("results/shared/A/Join/summary.txt", "private/summary.txt",
                     "work/Pair__A/target", "missing/../results/private"):
            with self.subTest(path=path):
                workflow.write_text(valid + f"gwf.task(Left({path!r}), alias='Escape')\n")
                self.assert_rejected_before_selection("managed storage")

    def test_preview_keeps_image_and_logical_bindings_on_their_owning_task(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() + """
from gwflow import CompositeTask, Task, task_template, shell

@task_template
def Decode(source):
    task = Task(inputs=[source])
    data = task.logical_input("data", identity="one", files={"part": "input.txt"}, metadata={})
    decode = task.target("decode", inputs=[data, source], image="tool.sif", outputs=["out"])
    decode << shell("cat {descriptor} {source} > out", descriptor=data, source=source)
    return task

@task_template
def Consumer(source):
    task = CompositeTask(inputs=[source])
    task.task(Decode(source))
    return task

gwf.task(Consumer(handle.outputs["report"]))
""")
        self.cli("run", "Common", "--dry-run")
        self.assertIn("image unavailable", self.cli("run", "--dry-run", success=False))
        (self.work / "tool.sif").touch()
        self.assertIn("Task Consumer/Decode depends on Pair__B", self.cli("run", "--dry-run"))
        workflow.write_text(workflow.read_text().replace('files={"part": "input.txt"}',
                                                         'files={"part": "results/shared/private"}'))
        self.assertIn("managed storage", self.cli("run", "Common", "--dry-run", success=False))

    def test_mixed_definitions_and_bypassed_exposures_are_rejected(self):
        workflow = self.work / "workflow.py"
        valid = workflow.read_text()
        for statement, reason in (
                ('pair.targets = Left("input.txt").targets', "computation targets"),
                ('pair.retained["leak"] = common.outputs["text"]', "immediate child"),
                ('pair.retained["invalid"] = "input.txt"', "immediate child")):
            with self.subTest(statement=statement):
                workflow.write_text(valid.replace("for key in", statement + "\nfor key in"))
                self.assertIn(reason, self.cli("run", "Common", "--dry-run", success=False))

    def test_selected_force_respects_an_omitted_owners_results(self):
        workflow = self.work / "workflow.py"
        composite = workflow.read_text()
        ordinary = composite.split("pair =")[0] + """
gwf.task(Left("extra.txt"), alias="Omitted", result_dir="shared/A/Join")
"""
        workflow.write_text(ordinary)
        self.run_complete()
        before = self.task_attempts()
        owned = self.work / "results/shared/A/Join/value.txt"
        identity = owned.stat().st_ino, owned.stat().st_mtime_ns
        workflow.write_text(composite)
        for options in (("--dry-run",), ()):
            output = self.cli("run", "Common", "--force", *options, success=False)
            self.assertIn("ownership conflict", output)
            self.assertIn("Omitted", output)
            self.assertIn("Pair__A/Join", output)
            self.assertNoSubmissions(output)
        workflow.write_text(composite.replace('result_dir=\'shared\'', 'result_dir="shared/other"'))
        preview = self.cli("run", "Common", "--force", "--dry-run")
        self.assertIn("Would submit 3 jobs across 1 Task", preview)
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete("Common", "--force"))
        workflow.write_text(ordinary)
        after = self.task_attempts()
        self.assertNotEqual(after["Common"], before["Common"])
        self.assertEqual(after["Omitted"], before["Omitted"])
        self.assertEqual(owned.read_text(), "extra\n")
        self.assertEqual((owned.stat().st_ino, owned.stat().st_mtime_ns), identity)

    def test_saved_handles_cannot_cross_boundaries_in_data_or_commands(self):
        workflow = self.work / "workflow.py"
        base = workflow.read_text() + """
from gwflow import shell
from library import Inner

inner = Inner("input.txt")
saved = inner.task(Left("input.txt"), alias="Private").outputs["text"]
parent = Pair(common.outputs["text"])
parent.inputs.append("input.txt")
parent.task(inner, alias="Nested")
"""
        for statement, reason in (
                ('gwf.task(Left(saved))', "private"),
                ('parent.task(Left(saved))', "private"),
                ('parent.retain("skipped", source=saved)', "immediate child"),
                ('foreign = Workflow().task(Left("input.txt"))\ngwf.task(Left(foreign.outputs["text"]))', "Foreign"),
                ('reader = Left("input.txt")\nreader.targets["write"] << shell("cat {x}", x=saved)\ngwf.task(reader)',
                 "private"),
                ('parent.inputs.remove(common.outputs["text"])', "boundary"),
                ('parent.inputs.remove("extra.txt")', "boundary"),
                ('parent.inputs.append(type(saved)(gwf, "Cyclic", "report"))', "cycle")):
            with self.subTest(statement=statement):
                workflow.write_text(base + statement + '\ngwf.task(parent, alias="Cyclic")\n')
                self.assert_rejected_before_selection(reason)

    def test_sibling_registrations_of_one_inner_definition_are_independent(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() + """
from gwflow import CompositeTask, task_template
from library import Inner, Join

@task_template
def Double():
    task = CompositeTask(inputs=["input.txt"])
    inner = Inner("input.txt")
    first = task.task(inner, key="1")
    inner.task(Left("input.txt"), alias="Extra")
    second = task.task(inner, key="2")
    task.task(Join(first.outputs["value"], second.outputs["value"]))
    return task

gwf.task(Double())
""")
        preview = self.cli("run", "Double", "--dry-run")
        self.assertIn("Task Double/Join depends on Double/Inner__1, Double/Inner__2", preview)
        self.assertIn("Task Double/Inner__2/Extra", preview)
        self.assertNotIn("Task Double/Inner__1/Extra", preview)
        for key in ("1", "2"):
            name = "Double/Inner__" + key
            self.assertIn(f"{name}.value <- {name}/Left.v1__A__B.text", preview)

    def test_preview_keeps_existing_top_level_log_filename_check_in_scope(self):
        alias = "a" * max(180, os.pathconf(self.work, "PC_NAME_MAX") - 75)
        with (self.work / "workflow.py").open("a") as workflow:
            workflow.write(f'gwf.task(Left("input.txt"), alias={alias!r})\n')
        self.cli("run", "Common", "--dry-run")
        self.assertIn("log filename", self.cli("run", alias, "--dry-run", success=False))

    def test_unrelated_unresolvable_alias_does_not_block_selected_preview(self):
        (self.work / "loop").symlink_to("loop")
        with (self.work / "workflow.py").open("a") as workflow:
            workflow.write('gwf.task(Left("loop"), alias="Broken")\n')
        self.cli("run", "Common", "--dry-run")
        self.assertIn("loop", self.cli("run", "Broken", "--dry-run", success=False))

    def test_recorded_ordinary_attempt_stays_accessible_after_adding_pair(self):
        workflow = self.work / "workflow.py"
        composite = workflow.read_text()
        workflow.write_text(composite.split("pair =")[0])
        self.run_complete()
        attempt = self.task_attempts()["Common"]
        workflow.write_text(composite)
        self.assertIn(attempt, self.cli("logs", "Common", "--details"))
        self.assertIn("confirmed inactive", self.cli("cancel", "Common", "--dry-run"))
        self.assertIn("No unresolved submissions", self.cli("recover", "Common"))

    def test_nested_image_target_rejects_an_incompatible_workflow_default_before_selection(self):
        workflow = self.work / "workflow.py"
        workflow.write_text("from gwf.executors import Bash, Conda\n" + workflow.read_text().replace(
            "Workflow()", 'Workflow(defaults={"executor": Conda("unused")}, '
            'preparation_defaults={"executor": Bash()}, completion_defaults={"executor": Bash()})'))
        library = self.work / "library.py"
        library.write_text(library.read_text().replace(
            'outputs=["summary", "diagnostics"]',
            'outputs=["summary", "diagnostics"], image="tool.sif", stage_as={"one": left, "two": right}'))
        self.assertIn("Bash executor", self.cli("run", "Common", "--dry-run", success=False))
