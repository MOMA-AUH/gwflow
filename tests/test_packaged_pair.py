"""The installed text report example from the authoring and operating guides."""

import json
import shutil

from support import FIXTURES, LocalBackendTestCase


class PackagedPairTests(LocalBackendTestCase):
    def make_workdir(self):
        # A trace path may contain literal braces as well as spaces.
        return super().make_workdir("gwflow {batch} ")

    def configure_workflow(self):
        self.workflow = self.work / "workflow.py"
        shutil.copy(FIXTURES / "packaged_tasks/pair-workflow.py", self.workflow)
        self.results = self.work / "results"
        self.summary = self.results / "Pair/Join/summary.txt"

    def test_pair_publishes_only_the_summary_owned_by_join(self):
        preview = self.cli("run", "Pair", "--dry-run", "--details")
        self.assertIn("Pair.report <- Pair/Join.summary", preview)
        self.assertIn("Would submit 11 jobs across 4 Tasks", preview)
        self.assertIn("Submitted 11 jobs across 4 Tasks", self.run_complete("Pair"))
        self.assertEqual(self.trace(), {"Left": 1, "Right": 1, "Join": 1})
        self.assertEqual({str(path.relative_to(self.results)) for path in self.files()},
                         {"Pair/Left/data.txt", "Pair/Left/index.txt", "Pair/Left/diagnostics.txt",
                          "Pair/Right/text.txt", "Pair/Join/summary.txt", "Pair/Join/diagnostics.txt"})
        self.assertEqual(self.summary.stat().st_nlink, 1)
        self.assert_report()

    def assert_report(self, *, index_first=False):
        data = (self.results / "Pair/Left/data.txt").read_text()
        generation, text = data.split(" ", 1)
        self.assertEqual(text, "hello\n")
        index = (self.results / "Pair/Left/index.txt").read_text()
        self.assertEqual(index, f"1 {generation}\n")
        lines = index + data if index_first else data + index
        self.assertEqual(self.summary.read_text(), lines + "extra\n")
        return generation

    def status(self, *selectors):
        result = self.cli_result("status", "--json", "--details", *selectors)
        report = json.loads(result.stdout)
        self.assertEqual(report["schema_version"], 1)
        rows = {row["name"]: row for row in report["tasks"]}
        self.assertEqual(len(rows), len(report["tasks"]))
        return rows

    def files(self):
        files = {}
        for path in self.results.rglob("*"):
            self.assertFalse(path.is_symlink(), path)
            if path.is_file():
                info = path.stat()
                files[path] = (path.read_bytes(), info.st_dev, info.st_ino, info.st_nlink)
        return files

    def assert_replaced(self, before, *names):
        after = self.status()
        self.assertEqual(after.keys(), before.keys())
        self.assertEqual({name for name in after if after[name]["attempt_id"] != before[name]["attempt_id"]},
                         set(names))
        return after

    def outside_after_cleanup(self):
        self.run_complete("Pair")
        generation = self.assert_report()
        before = self.status()
        left = "Pair/Left"
        outputs = {self.results / left / name for name in ("data.txt", "index.txt", "diagnostics.txt")}
        installed = self.files()
        preview = self.cli("clean", left)
        self.assertIn("Retained outputs — 3 eligible", preview)
        self.assertIn(before[left]["attempt_id"], preview)
        for path in outputs:
            self.assertIn(f"Output {path}: Eligible", preview)
        self.assertEqual(self.files(), installed)
        self.assertEqual(self.status(), before)

        kept = {path: value for path, value in installed.items() if path not in outputs}
        for outcome in ("Removed", "Already removed"):
            receipt = self.cli("clean", left, "--delete")
            for path in outputs:
                self.assertIn(f"Output {path}: {outcome}", receipt)
            self.assertEqual(self.files(), kept)
        self.assertIn("No files removed", receipt)
        self.assertIn("work already removed", receipt)
        self.assertEqual(self.status(), before)
        self.cli("wait", "Pair", "--timeout", "10")
        self.assertNoSubmissions(self.cli("run", "Pair"))
        self.assertEqual(self.files(), kept)

        with self.workflow.open("a") as workflow:
            workflow.write('from report_task.pair import Outside\ngwf.task(Outside(pair.outputs["report"]))\n')
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete("Outside"))
        self.assertEqual(self.trace(), {"Left": 1, "Right": 1, "Join": 1, "Outside": 1})
        copy = self.results / "Outside/text.txt"
        self.assertEqual(copy.read_bytes(), installed[self.summary][0])
        after = self.files()
        del after[copy]
        self.assertEqual(after, kept)
        self.assertEqual(self.status("Pair", "Pair/*"), before)
        self.assertEqual((self.work / "input.txt").read_text(), "hello\n")
        self.assertEqual((self.work / "extra.txt").read_text(), "extra\n")
        return generation

    def test_changed_join_regenerates_both_inputs_once_after_outside_reads_cleaned_pair(self):
        original = self.outside_after_cleanup()
        before = self.status()
        left = "Pair/Left"
        write, = [job for job in before[left]["jobs"] if job["name"].endswith("__write")]
        submission = write["submission_name"]
        self.assertIn(original, self.cli("logs", submission, "--no-pager"))

        self.workflow.write_text(self.workflow.read_text().replace(
            '"extra.txt"', '"extra.txt", index_first=True'))
        preview = self.cli("run", "Pair", "--dry-run", "--details")
        self.assertIn("Would submit 8 jobs across 3 Tasks", preview)
        self.assertRegex(preview, r"Task Pair/Right\s+Reuse\s")
        self.assertFalse((self.results / left / "data.txt").exists())
        self.assertIn("Submitted 8 jobs across 3 Tasks", self.run_complete("Pair"))
        after = self.assert_replaced(before, "Pair", left, "Pair/Join")
        self.assertEqual(self.trace(), {"Left": 2, "Right": 1, "Join": 2, "Outside": 1})
        fresh = self.assert_report(index_first=True)
        self.assertNotEqual(fresh, original)
        self.assertTrue((self.results / left / "diagnostics.txt").is_file())
        self.assertIn(fresh, self.cli("logs", write["name"], "--no-pager"))
        self.assertIn(original, self.cli("logs", submission, "--no-pager"))
        history = self.cli("logs", left, "--history", "--details")
        self.assertIn(submission, history)
        self.assertIn(before[left]["attempt_id"], history)
        self.assertIn(after[left]["attempt_id"], history)

    def test_select_one_nested_pair_without_forcing_the_shared_standalone_left(self):
        shutil.copy(FIXTURES / "packaged_tasks/pair-batch.py", self.workflow)
        first = "Batch/Pair__A"
        second = "Batch/Pair__B"
        self.run_complete("Batch")
        before = self.status()
        self.assertEqual(len(before), 10)
        self.assertEqual(len({row["attempt_id"] for row in before.values()}), 10)
        shared = (self.results / "Left/data.txt").read_text()
        self.assertTrue(shared.endswith(" extra\n"))
        for pair in (first, second):
            self.assertTrue((self.results / pair / "Join/summary.txt").read_text().endswith(shared))
        self.assertEqual(self.trace(), {"Left": 3, "Right": 2, "Join": 2})

        self.workflow.write_text(self.workflow.read_text().replace('("A", "B")', '("B", "A")'))
        self.assertNoSubmissions(self.cli("run"))
        self.assertEqual(self.status(), before)

        selected = self.status(first, "Batch/Pair__?", first + "/*", first + "/Join")
        self.assertEqual(set(selected), {first, second, first + "/Left", first + "/Right", first + "/Join"})
        self.assertEqual(self.status("Batch"), {"Batch": before["Batch"]})
        self.assertEqual(self.status(first), {first: before[first]})
        join = selected[first + "/Join"]["name"]
        self.assertEqual(self.status(join), {join: before[join]})

        snapshot = self.files()
        selectors = (first, "Batch/P?ir__A", join)
        preview = self.cli("run", *selectors, "--force", "--dry-run")
        self.assertIn("Execution scope: 5 Tasks", preview)
        self.assertRegex(preview, r"Task Left\s+Reuse\s")
        self.assertIn("Would submit 11 jobs across 4 Tasks", preview)
        self.assertEqual(self.files(), snapshot)
        self.assertIn("Submitted 11 jobs across 4 Tasks", self.run_complete(*selectors, "--force"))
        after = self.assert_replaced(before, first, first + "/Left", first + "/Right", join)
        self.assertEqual(self.trace(), {"Left": 4, "Right": 3, "Join": 3})
        self.cli("wait", first, "--timeout", "10")
        invalid = self.cli("wait", "Batch", "--timeout", "10", success=False)
        self.assertIn("Batch invalidated", invalid)
        self.assertIn(before[first]["attempt_id"], invalid)
        self.assertIn(after[first]["attempt_id"], invalid)
        self.assertEqual(self.status(), after)

        self.assertIn("Submitted 2 jobs across 1 Task", self.run_complete("Batch"))
        self.cli("wait", "--timeout", "10")
        self.cli("clean", first, "--delete")
        final = self.files()
        self.assertFalse((self.results / first / "Left/data.txt").exists())
        for path, state in snapshot.items():
            if not path.is_relative_to(self.results / first):
                self.assertEqual(final[path], state)
        self.assertNoSubmissions(self.cli("run"))
