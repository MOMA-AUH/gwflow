"""Composite status through the installed CLI and local workers."""

import asyncio
import json
import os
import re
import shutil
import unittest
from unittest.mock import patch

from gwflow.browser.app import StatusBrowser
import test_browser_interaction
import test_managed_recovery
from fixtures.status_consumer_v1 import consume
from support import FIXTURES, LocalBackendTestCase
from terminal_session import TerminalSession
from test_browser_interaction import visible_text


class FruitStatusTests(LocalBackendTestCase, unittest.IsolatedAsyncioTestCase):
    browser = test_browser_interaction.BrowserInteractionTests.browser
    shown = test_browser_interaction.BrowserInteractionTests.shown
    inject = test_managed_recovery.ManagedCoordinationTests.inject

    def configure_workflow(self, **options):
        shutil.copy(FIXTURES / "fruit.py", self.work / "workflow.py")
        (self.work / "a.txt").write_text("pear\napple\npear\n")
        (self.work / "b.txt").write_text("pear\nbanana\napple\n")

    def repeated_baskets(self):
        workflow = self.work / "workflow.py"
        definitions = workflow.read_text().split("gwf = Workflow()")[0]
        workflow.write_text(definitions.replace("alias=name", "key=name") +
                            'gwf = Workflow()\n'
                            'gwf.task(Baskets("a.txt", "b.txt"), key="west")\n'
                            'gwf.task(Sort("a.txt"), alias="Sample", key="A")\n'
                            'gwf.task(Baskets("a.txt", "b.txt"), alias="Baskets", key="east")\n')

    def recovery_tree(self, env):
        self.enterContext(patch.dict(os.environ, env))
        workflow = self.work / "workflow.py"
        app = StatusBrowser((["--file", str(workflow), "--backend", "recovery_fixture"], ()), tree=True)
        self.addCleanup(app.close_inspection)
        return app

    def fail_first_sort(self, selection):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace(
            "LC_ALL=C sort {source}", "grep -q banana {source} && LC_ALL=C sort {source}"))
        self.cli("run", selection)
        self.settle()

    async def test_collapsed_market_counts_one_failure_across_inheriting_composites(self):
        self.fail_first_sort("Market")
        result = self.cli_result("status", "--json", "--details", "Market")
        market, = consume(result.stdout, details=True, exit_code=0)["tasks"]
        self.assertEqual(set(market), {"name", "state", "attempt_id", "next_action", "progress", "jobs", "reason"})
        self.assertEqual((market["state"], market["progress"]["total"]), ("failed", 2))
        self.assertIn("Market/Baskets/A failed", market["reason"]["message"])
        output = self.cli("status", "--plain")
        for task in ("Market/Baskets", "Market/Count"):
            self.assertRegex(output, task + r"\s+failed.*Task Market/Baskets/A failed")
        app = self.browser()
        async with app.run_test(size=(80, 24)) as pilot:
            tree = await self.shown(app, pilot, "▸ Market")
            self.assertIn("Descendants: 1 failed, 1 blocked", tree)
            self.assertIn("Task Market/Baskets/A failed", tree)
            self.assertIn("retry available", tree)
            await pilot.press("right")
            tree = visible_text(app)
            self.assertRegex(tree, r"▸ Baskets.*failed[\s\S]*Descendants: 1 failed")
            self.assertIn("Count", tree)
            await pilot.press("c", "p")
            self.assertIn("▾ Baskets", visible_text(app))
            await pilot.press("enter")
            self.assertIn("Tasks > Market/Baskets/A", visible_text(app))
            await pilot.press("escape", "p", "enter")
            self.assertIn("Tasks > Market/Baskets/A", visible_text(app))

    async def test_problem_cycle_includes_an_independently_blocked_count(self):
        self.fail_first_sort("Market/Baskets/A")
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace(
            'outputs=["counts"]', 'outputs=["counts"], image="missing.sif", stage_as={"one": first, "two": second}'))
        app = self.recovery_tree(self.inject(record_status=True))
        async with app.run_test(size=(80, 24)) as pilot:
            tree = await self.shown(app, pilot, "▸ Market")
            self.assertIn("Descendants: 1 failed, 1 blocked", tree)
            self.assertIn("p Problems", tree)
            record = self.work / "backend-observations.jsonl"
            captured = record.read_bytes()
            self.assertTrue(captured)
            for name in ("Market/Baskets/A", "Market/Count", "Market/Baskets/A"):
                await pilot.press("p", "enter")
                self.assertIn(f"Tasks > {name}", visible_text(app))
                await pilot.press("escape")
            self.assertEqual(record.read_bytes(), captured)

    def fail_baskets_then_block_a(self, job, **options):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps(options))
        env = self.inject(job_fault="child_6_Market_7_Baskets__" + job)
        self.cli("-b", "recovery_fixture", "run", "Market/Baskets", env=env)
        self.settle()
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace(
            'outputs=["sorted"]', 'outputs=["sorted"], image="missing.sif" if source == "a.txt" else None'))
        result = self.cli_result("status", "--json", "--details", "Market/Baskets")
        parent, = consume(result.stdout, details=True, exit_code=0)["tasks"]
        return parent

    async def test_parent_completion_failure_remains_a_problem_when_child_becomes_blocked(self):
        self.run_complete("Market/Baskets/A")
        parent = self.fail_baskets_then_block_a("gwflow_complete", crash_before_completion=True)
        self.assertEqual(parent["state"], "blocked")
        self.assertEqual([job["state"] for job in parent["jobs"]], ["completed", "failed"])
        app = self.browser(tree=True)
        async with app.run_test(size=(100, 30)) as pilot:
            tree = await self.shown(app, pilot, "▸ Market")
            self.assertIn("Descendants: 1 failed, 2 blocked", tree)
            await pilot.press("right")
            self.assertIn("Own lifecycle: failed", visible_text(app))
            await pilot.press("c")
            for name in ("Market/Baskets", "Market/Baskets/A"):
                await pilot.press("p", "enter")
                self.assertIn(f"Tasks > {name}\n", visible_text(app))
                await pilot.press("escape")
            await pilot.press("slash", *"s/a", "enter", "p")
            tree = visible_text(app)
            self.assertIn("Baskets (context)", tree)
            self.assertIn("Problems hidden. Clear / search", tree)
            self.assertNotIn("Own lifecycle", tree)
            await pilot.press("enter")
            self.assertIn("Tasks > Market/Baskets/A", visible_text(app))

    async def test_problem_navigation_explains_hidden_origins_and_respects_both_filters(self):
        self.fail_first_sort("Market/Baskets/A")
        app = self.browser(tree=True, statuses=("reusable",))
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "Showing 0 of 5 selected Tasks")
            await pilot.press("p")
            self.assertIn("Problems hidden. Clear with f c Enter", visible_text(app))
            await pilot.press("f", "c", "enter", "slash", *"baskets", "enter", "c")
            tree = visible_text(app)
            self.assertIn("Descendants: 1 failed, 1 blocked", tree)
            self.assertIn("Problems hidden. Clear / search", tree)
            await pilot.press("slash", "ctrl+shift+a", *"count", "enter", "p")
            tree = visible_text(app)
            self.assertIn("Problems hidden. Clear / search", tree)
            self.assertIn("Showing 1 of 5 selected Tasks", tree)
            self.assertNotIn("▾ Baskets", tree)
            await pilot.press("slash", "ctrl+shift+a", "backspace", "enter", "p")
            self.assertNotIn("Problems hidden", visible_text(app))
            await pilot.resize_terminal(40, 12)
            await pilot.pause()
            self.assertRegex(visible_text(app), r"(?m)^ +A\b.*\n +✗ failed +0/1")
            await pilot.press("enter")
            self.assertIn("Tasks > Market/Baskets/A", visible_text(app))

    async def test_preparation_failure_survives_a_later_problem_in_a_finished_producer(self):
        parent = self.fail_baskets_then_block_a("gwflow_prepare", crash_before_baseline=True)
        self.assertEqual(parent["jobs"][0]["state"], "failed")
        app = self.browser(tree=True)
        async with app.run_test(size=(100, 30)) as pilot:
            tree = await self.shown(app, pilot, "▸ Market")
            self.assertIn("Descendants: 1 failed, 2 blocked", tree)
            await pilot.press("p", "enter")
            self.assertIn("Tasks > Market/Baskets\n", visible_text(app))

    async def test_problem_key_does_not_visit_a_producer_outside_the_selection(self):
        self.fail_first_sort("Market/Baskets/A")
        app = self.browser(tree=True, selectors=("Market/Count",), statuses=("failed",))
        async with app.run_test(size=(80, 24)) as pilot:
            tree = await self.shown(app, pilot, "Showing 0 of 1 selected Tasks")
            self.assertIn("Problems hidden. Clear with f c Enter", tree)
            await pilot.press("f", "c", "enter")
            await pilot.press("p")
            tree = visible_text(app)
            self.assertIn("Task Market/Baskets/A failed", tree)
            self.assertIn("Origin outside selection", tree)
            self.assertNotIn("Problems hidden", tree)
            self.assertNotIn("▾ Baskets", tree)
            await pilot.press("enter")
            self.assertIn("Tasks > Market/Count", visible_text(app))

    async def test_explicit_ordinary_tree_skips_readers_waiting_on_the_failed_sort(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().split("gwf = Workflow()")[0] +
                            'gwf = Workflow()\n'
                            'a = gwf.task(Sort("a.txt"), alias="A")\n'
                            'gwf.task(Count(a.outputs["fruit"], "b.txt"))\n')
        self.fail_first_sort("Count")
        app = self.browser(tree=True)
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "Showing 2 of 2 selected Tasks")
            await pilot.press("end", "p", "p", "enter")
            self.assertIn("Tasks > A\n", visible_text(app))
        app = self.browser(tree=True, selectors=("Count",))
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "Showing 1 of 1 selected Tasks")
            await pilot.press("p")
            self.assertIn("Origin outside selection", visible_text(app))

    async def test_problem_key_from_job_in_selected_subtree_counts_only_selected_descendants(self):
        self.fail_first_sort("Market")
        app = self.browser(tree=True, details=True, selectors=("Market/Baskets", "*/A"))
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "Showing 3 of 3 selected Tasks")
            await pilot.press("c")
            tree = visible_text(app)
            self.assertIn("▸ Market (context)", tree)
            self.assertIn("Descendants: 1 failed", tree)
            self.assertNotIn("blocked", tree)
            await pilot.press("e", "end", "p", "enter")
            self.assertIn("Tasks > Market/Baskets/A", visible_text(app))

    async def test_problem_key_reveals_both_sibling_groups_and_cycles_within_a_search(self):
        self.repeated_baskets()
        west, east = "Baskets__west/Sort__A", "Baskets__east/Sort__B"
        self.run_complete(west, east)
        env = self.inject(job_states={
            "child_13_Baskets__west_7_Sort__A__gwflow_complete": "CANCELLED",
            "child_13_Baskets__east_7_Sort__B__gwflow_complete": "FAILED",
        })
        result = self.cli_result("-b", "recovery_fixture", "status", "--json", west, east, env=env)
        rows = consume(result.stdout, details=False, exit_code=0)["tasks"]
        self.assertEqual({row["name"]: row["state"] for row in rows}, {west: "canceled", east: "failed"})
        app = self.recovery_tree(env)
        async with app.run_test(size=(110, 36)) as pilot:
            tree = await self.shown(app, pilot, "▸ [group] Baskets")
            self.assertIn("Descendants: 1 failed, 1 canceled", tree)
            await pilot.press("p")
            self.assertEqual(visible_text(app).count("▾ [group] Sort"), 2)
            await pilot.press("enter")
            self.assertIn(f"Tasks > {west}", visible_text(app))
            await pilot.press("escape", "p", "enter")
            self.assertIn(f"Tasks > {east}", visible_text(app))
            await pilot.press("escape", "slash", *"west", "enter", "c")
            tree = visible_text(app)
            self.assertIn("Descendants: 1 failed, 1 canceled", tree)
            self.assertIn("Problems hidden. Clear / search", tree)
            await pilot.press("p", "p", "enter")
            self.assertIn(f"Tasks > {west}", visible_text(app))

    def test_static_tree_groups_selected_siblings_before_filtering(self):
        self.repeated_baskets()
        self.run_complete("Baskets__west")
        tree = self.cli("status", "--tree")
        self.assertIn("7 of 7 Tasks selected", tree)
        self.assertEqual([" ".join(line.split()) for line in tree.splitlines() if "/" in line], [
            "[group] Baskets 2/4 1/2 reusable",
            "|- Baskets__west reusable 2/2 work present",
            "| `- [group] Sort 2/2 2/2 reusable",
            "| |- Baskets__west/Sort__A reusable 1/1 work present",
            "| `- Baskets__west/Sort__B reusable 1/1 work present",
            "`- Baskets__east pending 0/2",
            "`- [group] Sort 0/2 0/2 reusable",
            "|- Baskets__east/Sort__A pending 0/1",
            "`- Baskets__east/Sort__B pending 0/1",
            "Sample__A pending 0/1",
        ])
        filtered = self.cli("status", "--tree", "--status", "pending")
        self.assertRegex(filtered, r"\[group\] Baskets\s+2/4\s+1/2 reusable")
        self.assertNotIn("Baskets__west", filtered)
        singletons = self.cli("status", "--tree", "*/Sort__A")
        self.assertNotIn("[group]", singletons)
        self.assertIn("Baskets__east/Sort__A", singletons)
        self.assertIn("Baskets__west/Sort__A", singletons)

    def test_static_filtered_tree_retains_subtree_totals_and_required_notices(self):
        self.repeated_baskets()
        self.run_complete("Baskets__west/Sort__A")
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() + 'gwf.task(Sort("missing"), alias="Broken")\n')
        pending = self.cli("status", "--tree", "--plain", "--status", "pending", "Baskets__west")
        self.assertRegex(pending, r"Baskets__west\s+pending\s+1/2")
        self.assertRegex(pending, r"\[group\] Sort\s+1/2\s+1/2 reusable")
        self.assertIn("Baskets__west/Sort__B", pending)
        self.assertNotIn("Sort__A", pending)
        self.assertNotIn("Workflow notices", pending)
        output = self.terminal_cli("status", "--tree", "--static", "--status", "reusable",
                                   width=120, no_color=True).stdout
        rows, notices = output.split("Workflow notices")
        self.assertIn("Baskets__west (context)", rows)
        self.assertRegex(rows, r"\[group\] Baskets\s+1/4.*0/2 reusable")
        self.assertIn("Baskets__west/Sort__A", rows)
        self.assertNotIn("Baskets__east", rows)
        self.assertIn("Broken (outside selection)", notices)

    async def test_search_reveals_nested_match_then_restores_the_original_branch(self):
        self.run_complete("Market/Baskets/A")
        workflow = self.work / "workflow.py"
        imports = self.work / "workflow-imports"
        workflow.write_text(workflow.read_text() +
                            f"\nwith open({str(imports)!r}, 'a') as stream: stream.write('import\\n')\n")
        app = self.recovery_tree(self.inject(record_status=True))
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "selected Tasks")
            record = self.work / "backend-observations.jsonl"
            captured = record.read_bytes()
            self.assertTrue(captured)
            await pilot.press("right", "right", "space")
            await pilot.resize_terminal(39, 12)
            await self.shown(app, pilot, "Terminal too small")
            await pilot.resize_terminal(40, 12)
            await self.shown(app, pilot, "▾ Baskets")
            await pilot.press("left")
            compact = visible_text(app)
            self.assertIn("▸ Baskets", compact)
            self.assertIn("1/2", compact)
            await pilot.resize_terminal(80, 24)
            await pilot.press("left", "left")
            await pilot.press("right", "end", "slash", *"s/a", "enter")
            tree = visible_text(app)
            self.assertIn("Showing 1 of 5 selected Tasks", tree)
            self.assertIn("▾ Market (context)", tree)
            self.assertIn("▾ Baskets (context)", tree)
            self.assertRegex(tree, r"\bA\s+1/1")
            self.assertNotIn("Count", tree)
            await pilot.press("f", "space", "enter")
            self.assertIn("Showing 0 of 5 selected Tasks", visible_text(app))
            await pilot.press("f", "c", "enter")
            await pilot.resize_terminal(40, 12)
            await pilot.press("end")
            self.assertIn("1/1", visible_text(app))
            await pilot.resize_terminal(80, 24)
            await pilot.press("enter")
            self.assertIn("Market/Baskets/A", visible_text(app))
            await pilot.press("escape", "slash", "ctrl+shift+a", "backspace", "enter")
            tree = visible_text(app)
            self.assertIn("▾ Market", tree)
            self.assertIn("▸ Baskets", tree)
            self.assertEqual(tree.count("0/1"), 1)
            await pilot.press("enter")
            self.assertIn("Tasks > Market/Count", visible_text(app))
            await pilot.press("q")
        self.assertEqual(imports.read_text(), "import\n")
        self.assertEqual(record.read_bytes(), captured)

    async def test_initial_state_filter_keeps_selected_sibling_totals_and_clears_within_scope(self):
        self.repeated_baskets()
        self.run_complete("Baskets__west/Sort__A")
        app = self.browser(tree=True, selectors=("Baskets__west",), statuses=("pending",))
        async with app.run_test(size=(80, 24)) as pilot:
            tree = await self.shown(app, pilot, "Showing 2 of 3 selected Tasks")
            self.assertRegex(tree, r"▾ Baskets__west\s+1/2")
            self.assertRegex(tree, r"▾ \[group\] Sort\s+1/2.*1/2 reusable")
            self.assertIn("Sort__B", tree)
            self.assertNotIn("Sort__A", tree)
            await pilot.press("slash", *"sort", "enter", "f", "c", "enter")
            tree = visible_text(app)
            self.assertIn("Baskets__west (context)", tree)
            self.assertIn("Sort__A", tree)
            self.assertIn("Sort__B", tree)
            await pilot.press("slash", "ctrl+shift+a", "backspace", "enter")
            tree = visible_text(app)
            self.assertIn("Showing 3 of 3 selected Tasks", tree)
            self.assertIn("▸ Baskets__west", tree)
            self.assertNotIn("Sort", tree)
            self.assertNotIn("east", tree)
            await pilot.press("q")

    async def test_filtered_refresh_preserves_manual_collapse_focus_and_scroll_across_insertions(self):
        workflow = self.work / "workflow.py"
        definitions = workflow.read_text().split("gwf = Workflow()")[0]
        declaration = definitions + 'gwf = Workflow()\n' + ''.join(
            f'gwf.task(Baskets("a.txt", "b.txt"), key="{i:02d}")\n' for i in range(16))
        workflow.write_text(declaration)
        app = self.browser(tree=True, statuses=("pending",))
        async with app.run_test(size=(80, 18)) as pilot:
            await self.shown(app, pilot, "Showing 48 of 48 selected Tasks")
            await pilot.press("slash", *"bask", "enter", "end", "left", "space", "up", "up")
            tree = visible_text(app)
            self.assertIn("▸ Baskets__15", tree)
            self.assertIn("▾ Baskets__14", tree)
            workflow.write_text(declaration.replace("gwf = Workflow()\n",
                                'gwf = Workflow()\ngwf.task(Baskets("a.txt", "b.txt"), key="new")\n')
                                + 'gwf.task(Baskets("a.txt", "b.txt"), key="last")\n')
            await pilot.press("r")
            refreshed = await self.shown(app, pilot, "Showing 54 of 54 selected Tasks")
            self.assertIn("State: pending; Name: bask", refreshed)
            self.assertIn("▸ Baskets__15", refreshed)
            self.assertIn("▾ Baskets__14", refreshed)
            self.assertIn("▾ Baskets__13", refreshed)
            self.assertNotIn("Baskets__last", refreshed)
            await pilot.press("enter")
            self.assertIn("Tasks > Baskets__14/A", visible_text(app))
            await pilot.press("q")

    async def test_refresh_opens_a_new_group_for_existing_search_matches(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().split("gwf = Workflow()")[0] +
                            'gwf = Workflow()\n'
                            'gwf.task(Sort("a.txt"), alias="WestCount")\n'
                            'gwf.task(Baskets("a.txt", "b.txt"), key="west")\n')
        app = self.browser(tree=True)
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "selected Tasks")
            await pilot.press("slash", *"west", "enter")
            self.assertIn("▾ Baskets__west", visible_text(app))
            workflow.write_text(workflow.read_text() + 'gwf.task(Baskets("a.txt", "b.txt"), key="east")\n')
            await pilot.press("r")
            tree = await self.shown(app, pilot, "Showing 4 of 7 selected Tasks")
            self.assertIn("▾ [group] Baskets", tree)
            self.assertIn("▾ Baskets__west", tree)
            self.assertNotIn("east", tree)
            await pilot.press("enter")
            self.assertIn("Tasks > WestCount", visible_text(app))
            await pilot.press("q")

    async def test_disappeared_tree_row_returns_to_parent_even_inside_a_new_group(self):
        workflow = self.work / "workflow.py"
        original = (workflow.read_text().split("gwf = Workflow()")[0] +
                    'gwf = Workflow()\n'
                    'gwf.task(Baskets("a.txt", "b.txt"), key="west")\n'
                    'gwf.task(Sort("a.txt"), alias="Other")\n')
        workflow.write_text(original)
        app = self.browser(tree=True)
        async with app.run_test(size=(120, 30)) as pilot:
            await self.shown(app, pilot, "selected Tasks")
            await pilot.press("right", "right", "down")
            workflow.write_text(original.replace("alias=name", 'alias="C" if name == "B" else name') +
                                'gwf.task(Baskets("a.txt", "b.txt"), key="east")\n')
            await pilot.press("r")
            tree = await self.shown(app, pilot, "Showing 7 of 7 selected Tasks")
            self.assertIn("▾ [group] Baskets", tree)
            self.assertIn("Item no longer available: Baskets__west/B", tree)
            self.assertIn("returned to Baskets__west", tree)
            await pilot.press("enter")
            self.assertIn("Tasks > Baskets__west\n", visible_text(app))
            await pilot.press("q")

    async def test_failed_refresh_retains_the_filtered_tree_until_a_task_disappears(self):
        workflow = self.work / "workflow.py"
        original = workflow.read_text()
        app = self.browser(tree=True, selectors=("Market/Baskets",))
        async with app.run_test(size=(120, 30)) as pilot:
            await self.shown(app, pilot, "selected Tasks")
            await pilot.press("slash", *"bask", "enter", "end")
            workflow.write_text(original.replace('gwf.task(Market("a.txt", "b.txt"))', ''))
            await pilot.press("r")
            failed = await self.shown(app, pilot, "Refresh failed")
            self.assertIn("Showing previous snapshot", failed)
            self.assertIn("▾ Baskets", failed)
            self.assertIn("Name: bask", failed)
            await pilot.press("enter")
            self.assertIn("Tasks > Market/Baskets/B", visible_text(app))
            workflow.write_text(original.replace("alias=name", 'alias="C" if name == "B" else name'))
            await pilot.press("r")
            tree = await self.shown(app, pilot, "no longer available")
            self.assertNotIn("Refresh failed", tree)
            self.assertRegex(tree, r"\bC\s+0/1")
            await pilot.press("enter")
            self.assertIn("Tasks > Market/Baskets\n", visible_text(app))
            await pilot.press("q")

    async def test_clearing_an_empty_state_filter_restores_explicit_focus_and_keeps_notices(self):
        (self.work / "b.txt").unlink()
        app = self.browser(tree=True, selectors=("Market/Baskets",), statuses=("reusable",))
        async with app.run_test(size=(120, 30)) as pilot:
            empty = await self.shown(app, pilot, "Showing 0 of 3 selected Tasks")
            self.assertIn("Workflow notices", empty)
            self.assertIn("Market/Baskets/B", empty)
            self.assertNotIn("Market (context)", empty)
            await pilot.press("f", "c", "enter")
            tree = visible_text(app)
            self.assertIn("Market (context)", tree)
            self.assertIn("▸ Baskets", tree)
            self.assertNotIn("Count", tree)
            await pilot.press("enter")
            self.assertIn("Tasks > Market/Baskets", visible_text(app))
            await pilot.press("q")

    async def test_keyboard_groups_keep_repeated_local_names_under_the_right_parent(self):
        self.repeated_baskets()
        self.run_complete("Baskets__west")
        app = self.browser(tree=True)
        async with app.run_test(size=(80, 24)) as pilot:
            text = await self.shown(app, pilot, "selected Tasks")
            self.assertRegex(text, r"▸ \[group\] Baskets\s+2/4.*1/2 reusable")
            self.assertIn("Sample__A", text)
            self.assertNotIn("Baskets__west", text)
            await pilot.resize_terminal(40, 12)
            await pilot.pause()
            self.assertIn("2/4", visible_text(app))
            self.assertIn("1/2 reusable", visible_text(app))
            await pilot.resize_terminal(120, 40)
            await pilot.press("right", "right", "space", "down", "right")
            self.assertRegex(visible_text(app), r"▾ \[group\] Sort\s+2/2.*2/2 reusable")
            await pilot.press("right", "enter")
            self.assertIn("Baskets__west/Sort__A", visible_text(app))
            self.assertIn("Targets completed: 1/1", visible_text(app))
            await pilot.press("escape", "left", "left", "down", "right", "right", "enter")
            self.assertRegex(visible_text(app), r"▾ \[group\] Sort\s+0/2.*0/2 reusable")
            await pilot.press("right", "enter")
            self.assertIn("Baskets__east/Sort__A", visible_text(app))
            self.assertIn("Targets completed: 0/1", visible_text(app))
            await pilot.press("escape", "c", "e", "down", "enter")
            self.assertIn("Tasks > Baskets__west", visible_text(app))
            self.assertIn("Targets completed: 2/2", visible_text(app))
            await pilot.press("q")

    async def test_empty_branch_has_no_target_fraction_or_bar(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().split("gwf = Workflow()")[0] + """
@task_template
def Empty():
    return CompositeTask(inputs=[])

gwf = Workflow()
parent = Baskets("a.txt", "b.txt")
parent.task(Empty())
gwf.task(parent)
""")
        plain = self.cli("status", "--plain")
        self.assertRegex(plain, r"Baskets\s+pending\s+0/2")
        self.assertRegex(plain, r"(?m)Baskets/Empty\s+pending\s+—$")
        for encoding, mark in (("utf-8", "—"), ("ascii", "-")):
            output = self.terminal_cli("status", "--static", env={"PYTHONIOENCODING": encoding},
                                       width=140, no_color=True).stdout
            self.assertRegex(output, rf"(?m)Baskets/Empty\s+pending\s+{mark}$")
            self.assertNotIn("0/0", output)
        app = self.browser(selectors=("Baskets/Empty",))
        async with app.run_test(size=(100, 24)) as pilot:
            tree = await self.shown(app, pilot, "selected Tasks")
            self.assertRegex(tree, r"Empty\s+—\s+○ pending")
            await pilot.press("enter")
            details = visible_text(app)
            self.assertIn("Targets completed: —", details)
            self.assertNotIn("0/0", details)
            await pilot.press("q")

    def test_grouped_progress_counts_nested_instances_of_one_factory_only_once(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().split("gwf = Workflow()")[0] + """
@task_template
def Batch(source, nested=False):
    task = CompositeTask(inputs=[source])
    task.task(Batch(source) if nested else Sort(source))
    return task

gwf = Workflow()
gwf.task(Batch("a.txt", nested=True), key="west")
gwf.task(Batch("b.txt"), key="east")
gwf.task(Batch("a.txt"), alias="Extra")
""")
        self.run_complete("Batch__west/Batch")
        overview = self.cli("status", "Batch__*", "*/Batch", "--grouped")
        self.assertIn("5 of 7 Tasks selected", overview)
        self.assertRegex(overview, r"(?m)^Sort\s+1/2\s+1 pending.*1/2\b")
        self.assertRegex(overview, r"(?m)^Batch\s+1/3\s+2 pending.*1/2\b")
        self.assertNotIn("Extra", overview)
        narrow = self.terminal_cli("status", "Batch__*", "--grouped", "--static",
                                   width=40, no_color=True).stdout
        self.assertEqual(narrow.count("Targets completed: 1/2"), 2)

    async def test_grouped_shortcut_combines_selected_children_across_parents(self):
        self.repeated_baskets()
        self.run_complete("Baskets__east/Sort__A")
        app = self.browser(tree=True, selectors=("*/Sort__?",))
        async with app.run_test(size=(120, 40)) as pilot:
            tree = await self.shown(app, pilot, "selected Tasks")
            self.assertEqual(tree.count("▾ [group] Sort"), 2)
            self.assertNotIn("Sample__A", tree)
            await pilot.press("enter")
            self.assertIn("Baskets__west/Sort__A", visible_text(app))
            await pilot.press("g")
            groups = visible_text(app)
            self.assertIn("Showing 4 of 4 selected Tasks", groups)
            self.assertRegex(groups, r"Sort\s+1/4.*1/4\b")
            self.assertNotIn("Baskets", groups)
            await pilot.press("enter")
            members = visible_text(app)
            self.assertRegex(members, r"Baskets__west/Sort__A\s+0/1")
            self.assertRegex(members, r"Baskets__east/Sort__A\s+1/1")
            await pilot.press("down", "down", "enter")
            self.assertIn("Baskets__east/Sort__A", visible_text(app))
            self.assertIn("Targets completed: 1/1", visible_text(app))
            await pilot.press("q")

    async def test_adding_a_sibling_on_refresh_keeps_the_focused_task_reachable(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() + '\ngwf.task(Sort("a.txt"), key="A")\n')
        app = self.browser(tree=True, selectors=("Sort__*",))
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "Sort__A")
            workflow.write_text(workflow.read_text() + 'gwf.task(Sort("b.txt"), key="B")\n')
            await pilot.press("r")
            tree = await self.shown(app, pilot, "Showing 2 of 2 selected Tasks")
            self.assertIn("▾ [group] Sort", tree)
            await pilot.press("enter")
            self.assertIn("Tasks > Sort__A", visible_text(app))
            await pilot.press("q")

    async def test_nested_group_keeps_its_marker_and_progress_after_resize(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().split("gwf = Workflow()")[0] + """
@task_template
def Box(source, depth):
    task = CompositeTask(inputs=[source])
    if depth:
        task.task(Box(source, depth - 1))
    else:
        for key in ("A", "B"):
            task.task(Sort(source), alias="FruitSamples", key=key)
    return task

gwf = Workflow()
gwf.task(Box("a.txt", 8))
""")
        app = self.browser(tree=True)
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "selected Tasks")
            await pilot.press("e", "end", "left")
            self.assertIn("▾ [group] FruitSamples", visible_text(app))
            await pilot.resize_terminal(40, 12)
            await pilot.press("space")
            tree = visible_text(app)
            self.assertIn("▸ [group] FruitSamples", tree)
            self.assertIn("0/2 reusable", tree)
            self.assertIn("0/2 [", tree)
            await pilot.press("q")

    def deep_baskets(self):
        workflow = self.work / "workflow.py"
        alias = "Fruit_" + "samples_" * 6 + "Baskets"
        workflow.write_text(workflow.read_text().split("gwf = Workflow()")[0] + f"""
@task_template
def Box(depth):
    task = CompositeTask(inputs=["a.txt", "b.txt"])
    if depth:
        task.task(Box(depth - 1))
    else:
        for key in ("west", "east"):
            task.task(Baskets("a.txt", "b.txt"), alias="{alias}", key=key)
    return task

gwf = Workflow()
gwf.task(Box(20))
""")
        return "Box/" * 21 + alias + "__east"

    async def test_deep_instances_keep_branch_controls_and_identity_through_resize(self):
        east = self.deep_baskets()
        app = self.browser(tree=True)
        async with app.run_test(size=(120, 40)) as pilot:
            await self.shown(app, pilot, "selected Tasks")
            await pilot.press("e", "end", "left")
            for size in ((120, 40), (80, 24), (40, 12)):
                with self.subTest(size=size):
                    await pilot.resize_terminal(30, 8)
                    await self.shown(app, pilot, "Terminal too small")
                    await pilot.resize_terminal(*size)
                    await pilot.pause()
                    tree = visible_text(app)
                    self.assertRegex(tree, r"…22 ▾ Fruit.*east\s+(?:○ pending\s+0/2 \[›+\]|0/2 \[›+\]\s+○ pending)")
                    await pilot.press("left")
                    self.assertRegex(visible_text(app), r"▸ Fruit.*east")
                    await pilot.press("right", "right")
                    self.assertRegex(visible_text(app), r"\bA\b")
                    await pilot.press("left")
            await pilot.press("enter", "shift+tab", "home")
            self.assertIn(east, re.sub(r"[^\w/]", "", visible_text(app)))
            await pilot.press("q")

    async def test_deep_child_context_and_expanded_jobs_fit_the_list(self):
        east = self.deep_baskets()
        app = self.browser(tree=True, selectors=(east + "/A",), details=True)
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "selected Tasks")
            for size in ((80, 24), (40, 12), (120, 40)):
                with self.subTest(size=size):
                    await pilot.resize_terminal(*size)
                    await pilot.press("left")
                    self.assertRegex(visible_text(app), r"▾ Fruit.*east \(context\)")
                    await pilot.press("right", "down")
                    tree = visible_text(app)
                    self.assertRegex(tree, r"gwflow_prepare\s+○ pending")
                    await pilot.press("left")
            await pilot.press("q")

    def test_conflicting_views_are_usage_errors_including_structured_json(self):
        conflict = self.cli_result("status", "--tree", "--grouped", success=False)
        self.assertEqual(conflict.returncode, 2)
        self.assertIn("--tree", conflict.stderr)
        self.assertIn("--grouped", conflict.stderr)
        for view in ("--tree", "--grouped"):
            result = self.cli_result("status", view, "--json", success=False)
            self.assertEqual(result.returncode, 2)
            error = consume(result.stdout, details=False, exit_code=result.returncode)["error"]
            self.assertEqual(error["code"], "usage_error")
            self.assertIn("--json", error["message"])
            self.assertIn(view, error["message"])

    def test_explicit_groups_keep_the_selected_scope(self):
        overview = self.cli("status", "*/Baskets", "--grouped")
        self.assertIn("3 of 5 Tasks selected", overview)
        self.assertRegex(overview, r"Group\s+Reusable\s+Other states")
        self.assertEqual(re.findall(r"(?m)^(\w+)\s+0/1", overview), ["A", "B", "Baskets"])
        self.assertNotIn("Market/Count", overview)
        self.assertIn("gwflow status '*/Baskets' --static", overview)

    def test_grouped_attention_keeps_explicit_static_output_and_scope(self):
        (self.work / "b.txt").unlink()
        overview = self.cli("status", "--grouped", "--static", "*/Baskets")
        self.assertIn("gwflow status '*/Baskets' --static --status blocked", overview)

    def test_explicit_groups_open_the_browser_within_the_selected_scope(self):
        session = TerminalSession([self.executable, "status", "*/Baskets", "--grouped"],
                                  cwd=self.work, size=(120, 30))
        self.addCleanup(session.close)
        session.wait_for("Showing 3 of 3 selected Tasks")
        session.wait_for("0/1", timeout=3)
        session.send("q")
        self.assertEqual(session.finish(), 0, session.text)

    async def test_ordinary_selection_uses_the_whole_workflow_to_choose_the_view(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() +
                            'gwf.task(Sort("b.txt"), key="west")\n'
                            'gwf.task(Sort("b.txt"), key="east")\n')
        (self.work / "a.txt").unlink()  # Only the unselected Market needs it.
        selectors = ("Sort__*",)
        static = await asyncio.to_thread(self.cli, "status", *selectors)
        self.assertIn("2 of 7 Tasks selected", static)
        self.assertRegex(static, r"\[group\] Sort\s+0/2\s+0/2 reusable")
        self.assertNotIn("Market", static)
        app = self.browser(selectors=selectors)
        async with app.run_test(size=(80, 24)) as pilot:
            tree = await self.shown(app, pilot, "Showing 2 of 2 selected Tasks")
            self.assertIn("▾ [group] Sort", tree)
            self.assertIn("Sort__west", tree)
            self.assertIn("Sort__east", tree)
            self.assertNotIn("Market", tree)
            await pilot.press("q")

    async def test_default_tree_tracks_reuse_across_filtered_refresh(self):
        app = self.browser()
        async with app.run_test(size=(80, 24)) as pilot:
            tree = await self.shown(app, pilot, "Showing 5 of 5 selected Tasks")
            self.assertRegex(tree, r"▸ Market\s+0/3\b")
            self.assertNotIn("Baskets", tree)
            await pilot.press("right", "right", "space", "right")
            self.assertRegex(visible_text(app), r"▾ Baskets\s+0/2\b")
            first = await asyncio.to_thread(self.run_complete, "Market/Baskets/A")
            self.assertIn("Submitted 3 jobs across 1 Task", first)
            await pilot.press("r")
            partial = await self.shown(app, pilot, "1/3")
            self.assertRegex(partial, r"▾ Baskets\s+1/2\b")
            self.assertRegex(partial, r"\bA\s+1/1.*reusable")
            await pilot.press("slash", *"baskets", "enter")
            selected = visible_text(app)
            self.assertIn("Showing 3 of 5 selected Tasks", selected)
            self.assertIn("Market (context)", selected)
            self.assertNotIn("Count", selected)
            remaining = await asyncio.to_thread(self.run_complete, "Market")
            self.assertIn("Submitted 10 jobs across 4 Tasks", remaining)
            await pilot.press("r")
            refreshed = await self.shown(app, pilot, "2/2")
            self.assertIn("Showing 3 of 5 selected Tasks", refreshed)
            self.assertNotIn("Count", refreshed)
            await pilot.press("slash", "ctrl+shift+a", "backspace", "enter")
            complete = visible_text(app)
            self.assertRegex(complete, r"▾ Market\s+3/3.*reusable")
            self.assertRegex(complete, r"▾ Baskets\s+2/2.*reusable")
            self.assertEqual(complete.count("1/1"), 3)
            await pilot.press("enter")
            self.assertIn("Tasks > Market/Baskets/A", visible_text(app))
            self.assertIn("Next action: Reuse", visible_text(app))
            await pilot.press("escape", "home")
            await pilot.resize_terminal(40, 12)
            await self.shown(app, pilot, "3/3")
            await pilot.press("g", "end")
            self.assertRegex(visible_text(app), r"Market[^\n]*\n\s+✓ 1/1 \[❯+\]\s+Targets completed 3/3 \[❯+\]")
            await pilot.press("q")

    def test_interactive_tree_starts_collapsed_and_reuses_one_inspection(self):
        self.run_complete("Market/Baskets/A")
        self.run_complete("Market")
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() +
                            "\nwith open('workflow-imports', 'a') as stream: stream.write('import\\n')\n")
        session = TerminalSession([self.executable, "-b", "recovery_fixture", "status"],
                                  cwd=self.work, env=self.inject(record_status=True))
        self.addCleanup(session.close)
        session.wait_for("Showing 5 of 5 selected Tasks")
        session.wait_for("3/3")
        session.wait_for("q Quit")
        self.assertIn("Market", session.text)
        self.assertNotIn("Baskets", session.text)
        self.assertNotIn("Count", session.text)
        captured = (self.work / "backend-observations.jsonl").read_bytes()
        self.assertTrue(captured)
        session.wait_for("2/2", after=session.send(" "))
        session.wait_for("1/1", after=session.send("e"))
        session.wait_for("Targets completed: 1/1", after=session.send("jj\r"))
        session.wait_for("Public job:", after=session.send("\r"))
        session.send("q")
        self.assertEqual(session.finish(), 0, session.text)
        self.assertEqual((self.work / "workflow-imports").read_text(), "import\n")
        self.assertEqual((self.work / "backend-observations.jsonl").read_bytes(), captured)

    async def test_interactive_tree_reveals_and_focuses_direct_matches(self):
        for selectors, selected, focused in (
            (("*/Baskets",), 3, "Market/Baskets"),
            (("*/A",), 1, "Market/Baskets/A"),
            (("Market", "*/A"), 5, "Market"),
        ):
            with self.subTest(selectors=selectors):
                app = self.browser(selectors=selectors)
                async with app.run_test(size=(80, 24)) as pilot:
                    text = await self.shown(app, pilot, "selected Tasks")
                    self.assertIn(f"Showing {selected} of {selected} selected Tasks", text)
                    if "Market" not in selectors:
                        self.assertIn("Market (context)", text)
                        self.assertNotIn("Count", text)
                    if selected == 3:
                        self.assertRegex(text, r"Baskets\s+0/2\b")
                        self.assertNotIn("0/1", text)
                    elif selected == 1:
                        self.assertIn("Baskets (context)", text)
                        self.assertRegex(text, r"\bA\s+0/1\b")
                        self.assertEqual(text.count("0/1"), 1)
                    else:
                        self.assertRegex(text, r"\bA\s+0/1\b")
                        self.assertEqual(text.count("0/1"), 3)
                    self.assertNotIn("Market/Baskets", text)
                    await pilot.press("enter")
                    details = await self.shown(app, pilot, "Targets completed:")
                    self.assertIn("Tasks > " + focused, details)
                    await pilot.press("q")

    async def test_tree_details_reveal_a_long_ordinary_name_beside_a_composite(self):
        workflow = self.work / "workflow.py"
        name = "Independent_" + "fruit_" * 14 + "final"
        workflow.write_text(workflow.read_text() + f'\ngwf.task(Sort("a.txt"), alias="{name}")\n')
        app = self.browser(tree=True)
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "Independent")
            await pilot.press("end", "enter", "shift+tab", "home")
            self.assertIn(name, re.sub(r"\W", "", visible_text(app)))
            await pilot.press("q")

    async def test_arrow_keys_and_space_explore_one_branch_at_a_time(self):
        app = self.browser(tree=True)
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "0/3")
            await pilot.press("right")
            text = visible_text(app)
            self.assertRegex(text, r"Baskets\s+0/2\b")
            self.assertRegex(text, r"Count\s+0/1\b")
            self.assertEqual(text.count("0/1"), 1)
            await pilot.press("right", "space")
            text = visible_text(app)
            self.assertEqual(re.findall(r"(\w+)\s+0/\d+", text), ["Market", "Baskets", "A", "B", "Count"])
            self.assertNotIn("Market/", text)
            await pilot.press("right", "enter")
            self.assertIn("Market/Baskets/A", visible_text(app))
            await pilot.press("escape", "left", "enter")
            details = visible_text(app)
            self.assertIn("Market/Baskets", details)
            self.assertIn("Targets completed: 0/2", details)
            self.assertIn("gwflow_prepare", details)
            self.assertIn("gwflow_complete", details)
            await pilot.press("escape", "left")
            self.assertEqual(visible_text(app).count("0/1"), 1)
            await pilot.press("left", "space")
            self.assertNotIn("Baskets", visible_text(app))
            await pilot.press("q")

    async def test_tree_expand_and_collapse_all_keep_jobs_hidden_and_keys_contextual(self):
        app = self.browser(tree=True)
        async with app.run_test(size=(120, 40)) as pilot:
            await self.shown(app, pilot, "0/3")
            await pilot.press("e")
            text = visible_text(app)
            self.assertEqual(text.count("0/1"), 3)
            self.assertNotIn("…2 ", text)
            self.assertNotIn("gwflow_prepare", text)
            self.assertIn("Space Toggle", text)
            await pilot.press("right", "right", "question_mark")
            help_text = visible_text(app)
            self.assertIn("expand all", help_text)
            self.assertIn("collapse all", help_text)
            self.assertIn("Enter opens Task details or toggles a sibling group", help_text)
            self.assertIn("originating", help_text)
            await pilot.press("escape", "f", "space", "c", "enter")
            self.assertIn("State: all", visible_text(app))
            self.assertEqual(visible_text(app).count("0/1"), 3)
            await pilot.press("c")
            self.assertNotIn("Baskets", visible_text(app))
            await pilot.press("enter")
            self.assertIn("Tasks > Market", visible_text(app))
            await pilot.press("escape", "right")
            self.assertEqual(visible_text(app).count("0/1"), 1)
            await pilot.press("g")
            self.assertIn("Reusable", visible_text(app))
            await pilot.press("question_mark")
            grouped_help = visible_text(app)
            self.assertIn("Enter opens a group", grouped_help)
            self.assertNotIn("expand all", grouped_help)
            await pilot.press("q")

    async def test_detailed_tree_brackets_children_and_opens_their_jobs_and_logs(self):
        app = self.browser(details=True)
        async with app.run_test(size=(120, 40)) as pilot:
            text = await self.shown(app, pilot, "0/3")
            prepare, complete = "gwflow_prepare", "gwflow_complete"
            self.assertEqual(re.findall(r"\b(Market|Baskets|A|B|Count|gwflow_prepare|gwflow_complete|sort|count)\b",
                                        text), [
                "Market", prepare,
                "Baskets", prepare, "A", prepare, "sort", complete, "B", prepare, "sort", complete, complete,
                "Count", prepare, "count", complete, complete,
            ])
            await pilot.press("right", "right", "down", "down", "enter")
            self.assertIn("Market/Baskets/A > sort", visible_text(app))
            self.assertIn("Observed state:", visible_text(app))
            await pilot.press("escape", "l")
            self.assertIn("Task: Market/Baskets/A", visible_text(app))
            self.assertIn("stdout", visible_text(app))
            await pilot.press("escape", "left", "enter")
            self.assertIn("Targets completed: 0/1", visible_text(app))
            self.assertIn("History", visible_text(app))
            await pilot.press("escape", "c")
            collapsed = visible_text(app)
            self.assertNotIn("Baskets", collapsed)
            self.assertEqual(collapsed.count(prepare), 1)
            self.assertEqual(collapsed.count(complete), 1)
            await pilot.press("e", "end", "enter")
            self.assertIn("Market__gwflow_complete", visible_text(app))
            await pilot.press("q")

    def test_plain_and_redirected_trees_expand_contiguous_subtrees_in_declaration_order(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace(
            '(("A", first), ("B", second))', '(("B", second), ("A", first))'))
        redirected = self.cli_result("status", "--tree").stdout
        plain = self.terminal_cli("status", "--plain", "--tree", "Market", "*/A", width=120).stdout
        self.assertEqual(self.cli_result("status").stdout, redirected)
        self.assertEqual(self.terminal_cli("status", "--plain", "Market", "*/A", width=120).stdout, plain)
        for output in (redirected, plain):
            self.assertNotRegex(output, r"\x1b\[|[❯›└├│]")
            self.assertIn("5 of 5 Tasks selected", output)
            self.assertEqual(re.findall(r"(?m)^(.*Market\S*) +pending", output), [
                "Market",
                "|- Market/Baskets",
                "|  |- Market/Baskets/B",
                "|  `- Market/Baskets/A",
                "`- Market/Count",
            ])

    def test_tree_shows_only_the_selected_path_with_context_ancestors(self):
        (self.work / "b.txt").unlink()
        output = self.cli("status", "--tree", "Market/Baskets/A")
        self.assertIn("1 of 5 Tasks selected", output)
        self.assertIn("Market (context)\n`- Market/Baskets (context)\n   `- Market/Baskets/A", output)
        self.assertNotIn("Market/Baskets/B", output)
        self.assertNotIn("Market/Count", output)
        self.assertNotIn("Workflow notices", output)
        self.assertNotIn("Ancestor Tasks:", output)

    def test_formatted_static_tree_keeps_connectors_context_and_progress_at_narrow_widths(self):
        for width in (40, 120):
            output = self.terminal_cli("status", "--tree", "--static", "*/Baskets",
                                       width=width, no_color=True).stdout
            self.assertEqual(self.terminal_cli("status", "--static", "*/Baskets",
                                               width=width, no_color=True).stdout, output)
            self.assertIn("Market (context)", output)
            self.assertIn("└─ Market/Baskets", output)
            self.assertIn("   ├─ Market/Baskets/A", output)
            self.assertIn("   └─ Market/Baskets/B", output)
            self.assertRegex(output, r"0/1\s+\[›+\]")

    def test_narrow_tree_keeps_connectors_attached_to_long_identifiers(self):
        workflow = self.work / "workflow.py"
        alias = "Watermelon__sample0123456"
        workflow.write_text(workflow.read_text().replace("alias=name", f"alias='{alias}' if name == 'A' else name"))
        output = self.terminal_cli("status", "--tree", "--details", "--static",
                                   width=40, no_color=True).stdout
        self.assertIn("│  ├─ Market/Baskets/" + alias, output)
        self.assertIn("│  │  ├─ child_6_Market_7_Baskets_1_B__sort", output)

    def test_tree_details_bracket_children_with_the_owning_lifecycle_jobs(self):
        output = self.cli("status", "--tree", "Market", "--details")
        self.assertRegex(output, r"(?m)^Market\s+pending\s+0/3\b")
        self.assertRegex(output, r"Market/Baskets\s+pending\s+0/2\b")
        self.assertNotIn("Own jobs:", output)
        baskets = "child_6_Market_7_Baskets"
        count = "child_6_Market_5_Count"
        self.assertEqual(re.findall(r"\b((?:child_6_Market|Market)\w*) +(?:\[\w+\] +)?pending", output), [
            "Market", "Market__gwflow_prepare",
            baskets + "__gwflow_prepare",
            baskets + "_1_A__gwflow_prepare", baskets + "_1_A__sort", baskets + "_1_A__gwflow_complete",
            baskets + "_1_B__gwflow_prepare", baskets + "_1_B__sort", baskets + "_1_B__gwflow_complete",
            baskets + "__gwflow_complete",
            count + "__gwflow_prepare", count + "__count", count + "__gwflow_complete",
            "Market__gwflow_complete",
        ])
        self.assertIn("|  |- Market/Baskets/B", output)
        self.assertIn("|  `- " + baskets + "__gwflow_complete [completion]", output)
        child = self.cli("status", "--tree", "*/A", "--details")
        self.assertEqual(child.count("[preparation]"), 1)
        self.assertEqual(child.count("[completion]"), 1)

    def test_composite_selection_includes_descendants_once_across_overlapping_selectors(self):
        for selectors in (("Market",), ("Market", "Market/Baskets/A", "*/Baskets")):
            with self.subTest(selectors=selectors):
                output = self.cli("status", *selectors)
                self.assertIn("5 of 5 Tasks selected", output)
                self.assertCountEqual(re.findall(r"(Market\S*)\s+pending", output), [
                    "Market", "Market/Baskets", "Market/Baskets/A", "Market/Baskets/B", "Market/Count",
                ])

    async def test_unknown_subtree_details_identify_each_unassessed_basket(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace(
            'outputs=["sorted"]', 'outputs=["sorted"], image="missing.sif"'))
        output = self.cli("status", "Market", "*/A", "--tree", "--details")
        market = next(line for line in output.splitlines() if line.startswith("Market "))
        self.assertRegex(market, r"blocked\s+\?/3\b")
        for name in ("Market/Baskets/A", "Market/Baskets/B"):
            self.assertRegex(market, name + r": .*image unavailable")
        formatted = self.terminal_cli("status", "Market", "--tree", "--static",
                                      width=120, no_color=True).stdout
        self.assertRegex(formatted, r"\?/3\s+\[/+\]")
        grouped = self.cli("status", "Market", "*/A", "--grouped", "--status", "blocked")
        self.assertRegex(grouped, r"(?m)^Market\s+0/1\s+1 blocked.*\?/3$")

        app = self.browser(selectors=("Market",))
        async with app.run_test(size=(80, 24)) as pilot:
            await self.shown(app, pilot, "selected Tasks")
            await pilot.press("enter", "shift+tab", "home")
            details = test_browser_interaction.visible_text(app)
            self.assertIn("Targets completed: ?/3", details)
            self.assertIn("Market/Baskets/B: image unavailable", details)
            await pilot.resize_terminal(40, 12)
            await pilot.press("home")
            self.assertIn("Targets completed: ?/3", test_browser_interaction.visible_text(app))
            await pilot.press("q")

    def test_child_shows_ancestor_context_without_inspecting_unrelated_siblings(self):
        (self.work / "b.txt").unlink()
        child = self.cli("status", "Market/Baskets/A", "--plain", "--grouped", "--details")
        self.assertIn("1 of 5 Tasks selected", child)
        self.assertIn("Ancestor Tasks: Market, Market/Baskets", child)
        self.assertIn("Market/Baskets/A", child)
        self.assertEqual(child.count("[preparation]"), 1)
        self.assertNotIn("Market/Baskets/B", child)
        self.assertNotIn("Market/Count", child)
        self.assertNotIn("Workflow notices", child)

        reader = self.cli("status", "Market/Count")
        self.assertIn("1 of 5 Tasks selected", reader)
        self.assertIn("Market/Baskets/B (outside selection)", reader)

    async def test_browser_selects_the_subtree_of_a_glob_match(self):
        app = self.browser(selectors=("*/Baskets",), grouped=True, details=True)
        async with app.run_test(size=(120, 30)) as pilot:
            text = await self.shown(app, pilot, "selected Tasks")
            self.assertIn("Showing 3 of 3 selected Tasks", text)
            self.assertIn("Ancestor Tasks: Market", text)
            self.assertRegex(text, r"Market/Baskets\s+0/2\b")
            self.assertIn("Market/Baskets/B", text)
            self.assertEqual(text.count("gwflow_prepare"), 3)
            self.assertNotIn("Market/Count", text)
            await pilot.press("enter")
            details = await self.shown(app, pilot, "Targets completed:")
            self.assertIn("Targets completed: 0/2", details)
            await pilot.press("q")

    def test_json_keeps_direct_matches_in_dependency_order_with_only_their_own_jobs(self):
        children = [("Market/Baskets/A", 3), ("Market/Baskets/B", 3), ("Market/Baskets", 2), ("Market/Count", 3)]
        for selectors, expected in (
            ((), [*children, ("Market", 2)]),
            (("Market/*",), children),
            (("Market",), [("Market", 2)]),
            (("Market", "*/Baskets", "*/A"), [("Market/Baskets/A", 3), ("Market/Baskets", 2), ("Market", 2)]),
        ):
            with self.subTest(selectors=selectors):
                result = self.cli_result("status", "--json", "--details", *selectors)
                report = consume(result.stdout, details=True, exit_code=result.returncode)
                self.assertEqual(set(report), {"schema_version", "tasks", "notices"})
                self.assertEqual(report["schema_version"], 1)
                self.assertEqual([(row["name"], len(row["jobs"])) for row in report["tasks"]], expected)
                self.assertEqual([row["progress"] for row in report["tasks"]],
                                 [{"completed": 0, "total": total} for _, total in expected])

    def test_market_reuses_the_selected_basket_and_counts_both_lists(self):
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete("Market/Baskets/A"))
        first = consume(self.cli_result("status", "*/A", "--json").stdout, details=False, exit_code=0)
        attempt = first["tasks"][0]["attempt_id"]
        self.assertIsNotNone(attempt)
        partial = self.cli("status", "Market", "*/Baskets", "*/A", "--tree", "--status", "pending")
        self.assertRegex(partial, r"(?m)^Market\s+pending\s+1/3\b")
        self.assertRegex(partial, r"Market/Baskets\s+pending\s+1/2\b")
        self.assertNotIn("Market/Baskets/A", partial)
        self.assertIn("Submitted 10 jobs across 4 Tasks", self.run_complete("Market"))
        output = self.cli("status", "Market", "--plain")
        self.assertIn("5 reusable", output)
        self.assertRegex(output, r"(?m)^Market\s+reusable\s+3/3\b")
        self.assertRegex(output, r"Market/Baskets\s+reusable\s+2/2\b")
        self.assertCountEqual(re.findall(r"(Market/\S+)\s+reusable\s+1/1\b", output),
                              ["Market/Baskets/A", "Market/Baskets/B", "Market/Count"])
        report = consume(self.cli_result("status", "--json").stdout, details=False, exit_code=0)
        tasks = {row["name"]: row for row in report["tasks"]}
        self.assertEqual(tasks["Market/Baskets/A"]["attempt_id"], attempt)
        for name in ("Market", "Market/Baskets"):
            self.assertEqual(tasks[name]["progress"], {"completed": 2, "total": 2})
        details = self.cli("status", "Market", "--details", "--plain")
        self.assertNotIn("Own jobs:", details)
        counts = self.work / "results/Market/Count/counts.txt"
        self.assertEqual(counts.read_text().split(), ["2", "apple", "1", "banana", "3", "pear"])


class CompositeStatusTests(LocalBackendTestCase):
    inject = test_managed_recovery.ManagedCoordinationTests.inject

    def configure_workflow(self):
        shutil.copy(FIXTURES / "composites.py", self.work / "library.py")
        (self.work / "workflow.py").write_text("""
from gwflow import Workflow
from library import Pair

gwf = Workflow()
for key in ("A", "B"):
    gwf.task(Pair("input.txt"), key=key)
""")

    def status(self, *selectors, details=True):
        flags = ("--details",) if details else ()
        result = self.cli_result("status", "--json", *flags, *selectors)
        return consume(result.stdout, details=details, exit_code=result.returncode)

    def run_with_fault(self, selector, job, **options):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps(options))
        self.cli("-b", "recovery_fixture", "run", selector, env=self.inject(job_fault=job))

    def test_globs_select_each_qualified_task_once_with_only_its_own_jobs(self):
        left = "Pair__A/Inner/Left.v1__A__B"
        report = self.status("Pair__A/*", "Pair__?/Inner", left)
        names = [row["name"] for row in report["tasks"]]
        self.assertCountEqual(names, [left, "Pair__A/Inner", "Pair__A/Join", "Pair__A/Right", "Pair__B/Inner"])
        self.assertEqual(report["notices"], [])
        for row in report["tasks"]:
            self.assertIsNone(row["attempt_id"])
            self.assertEqual((row["state"], row["next_action"], row["reason"]["code"]),
                             ("pending", "run", "no_attempt"))
            total = 2 if row["name"].endswith("/Inner") else 3
            self.assertEqual(row["progress"], {"completed": 0, "total": total})
            self.assertEqual(len(row["jobs"]), total)
            self.assertTrue(all(job["submission_name"] is None for job in row["jobs"]))
        unmatched = ("Pair__A/join", "pair__B/*")
        error = self.cli_result("status", "--json", left, *unmatched, success=False)
        document = consume(error.stdout, details=False, exit_code=error.returncode)
        for selector in unmatched:
            self.assertIn(selector, document["error"]["message"])
        self.assertFalse((self.work / "results").exists())
        self.assertFalse((self.work / "work").exists())
        selected, = [name for name in names if name.endswith("/Left.v1__A__B")]
        self.assertIn("Submitted 3 jobs across 1 Task", self.run_complete(selected))
        after = self.status(details=False)
        self.assertEqual(len(after["tasks"]), 10)
        self.assertEqual([row["name"] for row in after["tasks"] if row["attempt_id"]], [left])

    def test_selecting_a_child_does_not_expose_a_private_output(self):
        join = "Pair__A/Join"
        self.run_complete(join)
        before = self.status(join)
        workflow = self.work / "workflow.py"
        valid = workflow.read_text()
        workflow.write_text(valid + """
from library import Left
gwf.task(Left("results/Pair__A/Join/diagnostics.txt"), alias="Outside")
""")
        error = self.cli_result("status", "--json", join, success=False)
        self.assertIn("managed storage", json.loads(error.stdout)["error"]["message"])
        workflow.write_text(valid)
        self.assertEqual(self.status(join), before)
        self.assertFalse((self.work / "results/Outside").exists())

    def test_selected_parent_and_join_explain_the_blocked_leaf_without_extra_rows(self):
        library = self.work / "library.py"
        library.write_text(library.read_text().replace(
            'outputs=["text"]', 'outputs=["text"], image="missing.sif" if source == "input.txt" else None'))
        left = "Pair__A/Inner/Left.v1__A__B"
        pair = "Pair__A"
        report = self.status(pair)
        row, = report["tasks"]
        self.assertEqual((row["name"], row["state"], row["next_action"]), (pair, "blocked", "run"))
        self.assertIn(left, row["reason"]["message"])
        self.assertIn("image unavailable", row["reason"]["message"])
        self.assertEqual(row["progress"], {"completed": 0, "total": 2})
        preview = self.cli("run", pair, "--dry-run", "--details", success=False)
        self.assertRegex(preview, r"Task Pair__A\s+Run\s+.*" + re.escape(left))
        self.assertIn("State: blocked; Jobs completed: 0/2", preview)
        plain = self.cli("status", pair, "--plain", "--status", "blocked")
        self.assertRegex(plain, r"(?m)^Pair__A\s+blocked\s+\?/3.*" + re.escape(left))
        self.assertNotIn("Pair__B", plain)
        join = pair + "/Join"
        row, = self.status(join)["tasks"]
        self.assertEqual(row["name"], join)
        self.assertIn(left, row["reason"]["message"])
        hidden = self.status(join, "--status", "reusable")
        self.assertEqual(hidden["tasks"], [])
        notice, = hidden["notices"]
        self.assertEqual((notice["code"], notice["task_names"]), ("workflow_blocked", [left]))
        self.assertFalse((self.work / "work").exists())

    def test_running_then_failed_child_explains_its_parent_without_adding_jobs(self):
        pair, join = "Pair__A", "Pair__A/Join"
        hold = self.work / "hold"
        started = self.work / "started"
        library = self.work / "library.py"
        library.write_text(library.read_text().replace(
            "cat {a} {b}", f"touch '{started}'; while test -e '{hold}'; do sleep .05; done; exit 1; cat {{a}} {{b}}"))
        hold.touch()
        try:
            self.cli("run", pair)
            self.wait_for(started.exists)
            active = {row["name"]: row for row in self.status(pair, join)["tasks"]}
            self.assertEqual((active[join]["state"], active[join]["next_action"]), ("running", "wait"))
            self.assertEqual((active[pair]["state"], active[pair]["next_action"]), ("queued", "wait"))
            self.assertEqual(active[pair]["progress"], {"completed": 0, "total": 2})
            self.assertEqual([job["state"] for job in active[pair]["jobs"]], ["queued", "queued"])
        finally:
            hold.unlink()
        self.settle()
        row, = self.status(pair)["tasks"]
        self.assertIn(join, row["reason"]["message"])
        self.assertEqual((row["state"], row["next_action"]), ("failed", "retry"))
        self.assertEqual(row["attempt_id"], active[pair]["attempt_id"])
        self.assertEqual([job["submission_name"] for job in row["jobs"]],
                         [job["submission_name"] for job in active[pair]["jobs"]])
        self.assertTrue(all(job["state"] in {"failed", "canceled"} for job in row["jobs"]))
        self.assertRegex(self.cli("status", pair, "--plain"), r"(?m)^Pair__A\s+failed\s+2/3.*Pair__A/Join failed")
        self.assertRegex(self.cli("run", pair, "--dry-run"), r"Task Pair__A\s+Retry\s+.*Pair__A/Join failed")

        (self.work / "results/Pair__A/Right/value.txt").unlink()
        deferred, = self.status(join)["tasks"]
        self.assertEqual((deferred["state"], deferred["next_action"]), ("failed", "defer"))
        self.assertIn("Pair__A/Right", deferred["reason"]["message"])
        self.assertIn("Pair__A/Right", self.cli("status", join, "--plain"))
        self.assertRegex(self.cli("run", join, "--dry-run"), r"Task Pair__A/Join\s+Defer\s+.*Pair__A/Right")

    def test_group_members_distinguish_repeated_children_and_open_real_jobs(self):
        inner = "Pair__A/Inner"
        self.run_complete(inner)
        row, = self.status(inner)["tasks"]
        self.assertEqual((row["state"], row["next_action"]), ("reusable", "reuse"))
        self.assertEqual(row["progress"], {"completed": 2, "total": 2})
        prepare, complete = row["jobs"]
        self.assertEqual(complete["name"], "child_7_Pair__A_5_Inner__gwflow_complete")
        overview = self.cli("status", "--grouped", "--status", "reusable")
        self.assertRegex(overview, r"(?m)^Inner\s+1/2\s+1 pending; 1 Task matches")
        selector = "Pair__?/Inner"
        static = self.terminal_cli("status", selector, "--static", "--details", width=140, no_color=True).stdout
        self.assertIn(inner, static)
        self.assertIn(prepare["name"], static)
        self.assertIn(complete["name"], static)
        self.assertIn("Pair__A/Inner/Left.v1__A__B", static)
        self.assertIn("Pair__B/Inner/Left.v1__A__B", static)
        session = TerminalSession([self.executable, "status", selector], cwd=self.work, size=(160, 40))
        self.addCleanup(session.close)
        session.wait_for("Pair__A (context)")
        session.wait_for("▸ Inner")
        session.wait_for("1/1")
        session.wait_for("Pair__B (context)")
        checkpoint = session.send("g")
        session.wait_for("1/2", after=checkpoint)
        # The newly selected children form the first group in dependency order.
        checkpoint = session.send("j\r")
        session.wait_for("Pair__B/Inner", after=checkpoint, timeout=5)
        session.wait_for(inner, after=checkpoint, timeout=5)
        checkpoint = session.send("\r")
        session.wait_for("Targets completed: 1/1", after=checkpoint)
        session.wait_for("Next action: Reuse", after=checkpoint)
        checkpoint = session.send("j\r")
        session.wait_for(complete["submission_name"], after=checkpoint)
        session.wait_for(row["attempt_id"], after=checkpoint)
        session.send("q")
        self.assertEqual(session.finish(), 0, session.text)
        self.assertEqual(self.status(inner)["tasks"], [row])

    def test_narrow_interactive_details_reveal_the_complete_qualified_name(self):
        workflow = self.work / "workflow.py"
        key = "x" * 28
        workflow.write_text(workflow.read_text().replace('"A", "B"', f'"sample42", "{key}"'))
        for name, progress in (("Pair__sample42/Inner/Left.v1__A__B", "0/1"), ("Pair__" + key, "0/3")):
            with self.subTest(name=name):
                session = TerminalSession([self.executable, "status", name], cwd=self.work, size=(40, 32))
                self.addCleanup(session.close)
                session.wait_for(progress)
                checkpoint = session.send("\r")
                session.wait_for("Targets completed:", after=checkpoint)
                session.wait_for(name, after=checkpoint, timeout=5)
                session.send("q")
                self.assertEqual(session.finish(), 0, session.text)

    def test_interrupted_completion_shows_the_pending_step_and_preserves_recorded_work(self):
        pair = "Pair__A"
        self.run_with_fault(pair, pair + "__gwflow_complete", crash_before_completion=True)
        self.settle()
        summary = self.work / "results/Pair__A/Join/summary.txt"
        installed = summary.stat()
        before = self.status(pair, pair + "/*")
        rows = {row["name"]: row for row in before["tasks"]}
        self.assertTrue(all(row["state"] == "reusable" for name, row in rows.items() if name != pair))
        self.assertEqual((rows[pair]["state"], rows[pair]["next_action"]), ("failed", "continue"))
        self.assertEqual(rows[pair]["progress"], {"completed": 1, "total": 2})
        self.assertIn("composite Completion", rows[pair]["reason"]["message"])
        plain = self.cli("status", pair, "--details", "--plain")
        self.assertRegex(plain, r"(?m)^Pair__A\s+failed\s+3/3.*composite Completion")
        preview = self.cli("run", pair, "--dry-run")
        self.assertRegex(preview, r"Task Pair__A\s+Continue\s+.*composite Completion")
        self.assertIn("Would submit 1 job across 1 Task", preview)
        self.assertEqual(self.status(pair, pair + "/*"), before)
        self.assertEqual(summary.read_text(), "hello\nextra\n")
        self.assertEqual((summary.stat().st_ino, summary.stat().st_mtime_ns), (installed.st_ino, installed.st_mtime_ns))
        self.assertIn("Submitted 1 job across 1 Task", self.cli("run", pair))
        self.settle()
        after, = self.status(pair)["tasks"]
        self.assertEqual((after["state"], after["next_action"]), ("reusable", "reuse"))
        self.assertEqual(after["attempt_id"], rows[pair]["attempt_id"])

    def test_selected_parent_distinguishes_child_compaction_from_computation_failure(self):
        pair, inner = "Pair__A", "Pair__A/Inner"
        self.run_with_fault(pair, "child_7_Pair__A_5_Inner__gwflow_complete", compaction_fault="after-consolidating")
        self.settle()
        child, = self.status(inner)["tasks"]
        self.assertEqual((child["state"], child["next_action"]), ("failed", "finish"))
        parent, = self.status(pair)["tasks"]
        message = parent["reason"]["message"]
        self.assertIn(inner, message)
        self.assertIn("record compaction unfinished", message)
        self.assertRegex(self.cli("status", pair, "--plain"), r"Pair__A/Inner.*record compaction unfinished")

    def test_selected_join_names_the_producer_awaiting_repair(self):
        pair, join, right = "Pair__A", "Pair__A/Join", "Pair__A/Right"
        self.run_complete(pair)
        before = self.status(pair, join)
        result = self.work / "results/Pair__A/Right/value.txt"
        result.unlink()
        for name in (pair, join):
            row, = self.status(name)["tasks"]
            self.assertEqual((row["name"], row["state"], row["next_action"]), (name, "deferred", "defer"))
            self.assertIn(right, row["reason"]["message"])
            self.assertIn(right, self.cli("status", name, "--plain"))
        repair = self.cli("status", pair, "--details", "--plain")
        self.assertRegex(repair, r"(?m)^\|- Pair__A/Right\s+repairable\s+1/1")
        self.assertRegex(repair, r"(?m)^Pair__A\s+deferred\s+3/3\b")
        self.assertFalse(result.exists())
        self.run_with_fault(right, "child_7_Pair__A_5_Right__gwflow_complete", gate_after_manifest=True)
        try:
            self.wait_for((self.work / "manifest-held").exists)
            repairing, = self.status(right)["tasks"]
            self.assertEqual((repairing["state"], repairing["next_action"]), ("finishing", "wait"))
            for row in self.status(pair, join)["tasks"]:
                self.assertEqual(row["next_action"], "defer")
                self.assertIn(right, row["reason"]["message"])
        finally:
            (self.work / "manifest-release").touch()
        self.finish()
        self.assertEqual(self.status(pair, join), before)
        (self.work / "input.txt").write_text("new left\n")
        for previous, planned in zip(before["tasks"], self.status(pair, join)["tasks"], strict=True):
            self.assertEqual(planned["attempt_id"], previous["attempt_id"])
            self.assertEqual(planned["next_action"], "run")
            self.assertEqual(planned["progress"]["completed"], 0)
            self.assertTrue(all(job["state"] == "pending" and job["observed_state"] == "completed"
                                for job in planned["jobs"]))
