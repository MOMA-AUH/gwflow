"""Forced attempts and their consumers through the installed CLI."""

import json
import re
import shutil

from support import FIXTURES, LocalBackendTestCase


class CompositeForceTests(LocalBackendTestCase):
    def configure_workflow(self):
        shutil.copy(FIXTURES / "composites.py", self.work / "library.py")
        (self.work / "workflow.py").write_text("""
from pathlib import Path
from shlex import quote

from gwflow import CompositeTask, Workflow, task_template
from library import Inner, Join, Left, Right

def trace(name):
    return f"echo {name} >> {quote(str(Path('trace.txt').resolve()))}; "

@task_template
def Pair(source, key):
    pair = CompositeTask(inputs=[source, "extra.txt"])
    inner = pair.task(Inner(source, trace=trace(key + "/Left")), result_dir="branch")
    right = pair.task(Right("extra.txt", trace=trace(key + "/Right")))
    join = pair.task(Join(inner.outputs["value"], right.outputs["text"], trace=trace(key + "/Join")))
    pair.retain("report", source=join.outputs["summary"])
    return pair

gwf = Workflow()
common = gwf.task(Left("input.txt", trace=trace("Common")), alias="Common")
for key in ("A", "B"):
    pair = gwf.task(Pair(common.outputs["text"], key), key=key, result_dir="shared/" + key)
    gwf.task(Left(pair.outputs["report"], trace=trace(key + "/Outside")), alias="Outside", key=key)
""")
        self.prefix = self.work / "results/shared/A"

    def assert_replaced(self, before, *names):
        after = self.task_attempts()
        self.assertEqual(after.keys(), before.keys())
        self.assertEqual({name for name in after if after[name] != before[name]}, set(names))
        return after

    def results(self):
        return {path: (path.read_bytes(), path.stat().st_ino, path.stat().st_mtime_ns)
                for path in (self.work / "results").rglob("*") if path.is_file()}

    def test_force_pair_refreshes_all_descendants_and_keeps_shared_prefix_and_other_instance(self):
        self.run_complete()
        before = self.task_attempts()
        trace = self.trace()
        marker = self.prefix / "branch/unrelated.txt"
        marker.write_text("keep\n")
        results = self.results()
        left = "Pair__A/Inner/Left.v1__A__B"
        forced_names = {"Pair__A", "Pair__A/Inner", left, "Pair__A/Right", "Pair__A/Join"}
        preview = self.cli("run", "Pair__A", "--force", "--dry-run")
        self.assertIn("Would submit 13 jobs across 5 Tasks", preview)
        self.assertIn("Execution scope: 6 Tasks", preview)
        self.assertRegex(preview, r"Task Common\s+Reuse\s")
        self.assertEqual(set(re.findall(r"^Task (\S+)\s+Run\s+requested --force", preview, re.M)), forced_names)
        removal = next(line for line in preview.splitlines() if "Would remove previous retained results" in line)
        self.assertEqual(set(removal.split(": ")[1].split(" when ")[0].split(", ")),
                         {left, "Pair__A/Right", "Pair__A/Join"})
        self.assertNoSubmissions(preview)
        self.assertEqual(self.task_attempts(), before)
        self.assertEqual(self.results(), results)
        self.assertEqual(self.trace(), trace)

        self.assertIn("Submitted 13 jobs across 5 Tasks", self.run_complete("Pair__A", "--force"))
        self.assert_replaced(before, *forced_names)
        trace.update(["A/Left", "A/Right", "A/Join"])
        self.assertEqual(self.trace(), trace)
        after = self.results()
        self.assertEqual(after.keys(), results.keys())
        for path in results:
            if path == marker or not path.is_relative_to(self.prefix):
                self.assertEqual(after[path], results[path])

    def test_force_nested_composite_only_and_detect_new_producer_when_join_is_next_selected(self):
        self.run_complete("Outside__A")
        before = self.task_attempts()
        inner = "Pair__A/Inner"
        left = inner + "/Left.v1__A__B"
        selectors = (inner, "Pair__A/I????", inner)
        preview = self.cli("run", *selectors, "--force", "--dry-run")
        self.assertIn("Execution scope: 3 Tasks", preview)
        self.assertIn("Would submit 5 jobs across 2 Tasks", preview)
        self.assertRegex(preview, r"Task Common\s+Reuse\s")
        self.assertIn("Submitted 5 jobs across 2 Tasks", self.run_complete(*selectors, "--force"))
        after_inner = self.assert_replaced(before, inner, left)
        self.assertEqual(self.trace(), {"Common": 1, "A/Left": 2, "A/Right": 1, "A/Join": 1, "A/Outside": 1})

        join = "Pair__A/Join"
        preview = self.cli("run", join, "--dry-run", "--details")
        self.assertIn(before[inner], preview)
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete(join))
        self.assert_replaced(after_inner, join)
        self.assertEqual(self.trace(), {"Common": 1, "A/Left": 2, "A/Right": 1, "A/Join": 2, "A/Outside": 1})

    def test_force_outside_then_join_alone_until_outside_is_next_selected(self):
        outside, join = "Outside__A", "Pair__A/Join"
        self.run_complete(outside)
        before = self.task_attempts()
        preview = self.cli("run", outside, "--force", "--dry-run")
        self.assertIn("Execution scope: 7 Tasks", preview)
        self.assertRegex(preview, r"Task Pair__A\s+Reuse\s")
        self.assertIn("Would submit 3 jobs across 1 Task", preview)
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete(outside, "--force"))
        after_outside = self.assert_replaced(before, outside)
        self.assertEqual(self.trace(), {"Common": 1, "A/Left": 1, "A/Right": 1, "A/Join": 1, "A/Outside": 2})

        preview = self.cli("run", join, "--force", "--dry-run")
        self.assertIn("Execution scope: 5 Tasks", preview)
        self.assertRegex(preview, r"Task Pair__A/Inner\s+Reuse\s")
        self.assertRegex(preview, r"Task Pair__A/Right\s+Reuse\s")
        self.assertIn("Would submit 3 jobs across 1 Task", preview)
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete(join, "--force"))
        after_join = self.assert_replaced(after_outside, join)
        self.assertEqual(self.trace(), {"Common": 1, "A/Left": 1, "A/Right": 1, "A/Join": 2, "A/Outside": 2})

        self.assertIn("Submitted 5 jobs across 2 Tasks", self.run_complete(outside))
        self.assert_replaced(after_join, "Pair__A", outside)
        self.assertEqual(self.trace(), {"Common": 1, "A/Left": 1, "A/Right": 1, "A/Join": 2, "A/Outside": 3})
        self.assertEqual((self.work / "results/Outside__A/value.txt").read_text(), "hello\nextra\n")

    def test_force_glob_requires_all_selectors_before_refreshing_a_nested_leaf(self):
        self.run_complete("Outside__A")
        before = self.task_attempts()
        results = self.results()
        pattern = "Pair__A/*Left.v1__A__B"
        unmatched = ("pair__A/*", "Pair__A/inner", "Join")
        for options in (("--dry-run",), ()):
            error = self.cli("run", "--force", pattern, *unmatched, *options, success=False)
            for selector in unmatched:
                self.assertIn(repr(selector), error)
            self.assertNoSubmissions(error)
        self.assertEqual(self.task_attempts(), before)
        self.assertEqual(self.results(), results)
        left = "Pair__A/Inner/Left.v1__A__B"
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete(pattern, left, "--force"))
        after = self.assert_replaced(before, left)
        row, = json.loads(self.cli_result("status", "--json", left).stdout)["tasks"]
        self.assertEqual(row["attempt_id"], after[left])
        self.assertEqual(self.trace(), {"Common": 1, "A/Left": 2, "A/Right": 1, "A/Join": 1, "A/Outside": 1})

    def test_force_join_requires_valid_inputs_and_refreshes_stale_producers(self):
        join = "Pair__A/Join"
        self.run_complete("Outside__A")
        before = self.task_attempts()
        results = self.results()
        source = self.work / "input.txt"
        source.unlink()
        for options in (("--dry-run",), ()):
            error = self.cli("run", join, "--force", *options, success=False)
            self.assertIn("input.txt", error)
            self.assertNoSubmissions(error)
        self.assertEqual(self.results(), results)
        source.write_text("changed\n")
        self.assertEqual(self.task_attempts(), before)
        preview = self.cli("run", join, "--force", "--dry-run")
        self.assertRegex(preview, r"Task Common\s+Run\s+input metadata changed")
        self.assertIn("Would submit 11 jobs across 4 Tasks", preview)
        self.assertIn("Submitted 11 jobs across 4 Tasks", self.run_complete(join, "--force"))
        self.assert_replaced(before, "Common", "Pair__A/Inner/Left.v1__A__B", "Pair__A/Inner", join)
        self.assertEqual(self.trace(), {"Common": 2, "A/Left": 2, "A/Right": 1, "A/Join": 2, "A/Outside": 1})
        self.assertEqual((self.prefix / "Join/summary.txt").read_text(), "changed\nextra\n")

    def test_bare_force_refreshes_both_instances_and_their_shared_producer_once(self):
        self.run_complete()
        before = self.task_attempts()
        self.assertIn("Would submit 35 jobs across 13 Tasks", self.cli("run", "--dry-run", "--force"))
        self.assertIn("Submitted 35 jobs across 13 Tasks", self.run_complete("--force"))
        self.assert_replaced(before, *before)
        self.assertEqual(self.trace(), {"Common": 2, "A/Left": 2, "A/Right": 2, "A/Join": 2, "A/Outside": 2,
                                        "B/Left": 2, "B/Right": 2, "B/Join": 2, "B/Outside": 2})
        self.assertNoSubmissions(self.cli("run"))
