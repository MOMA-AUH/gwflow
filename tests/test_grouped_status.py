"""Grouped status through installed CLI observations of declared Tasks."""

import re

from support import LocalBackendTestCase
import test_fresh
import test_graphs
import test_inspection


class GroupedStatusTests(LocalBackendTestCase):
    inject = test_fresh.FreshAttemptTests.inject
    settle = test_graphs.TaskGraphTests.settle
    snapshot = test_inspection.LifecycleInspectionTests.snapshot
    def configure_workflow(self):
        (self.work / "library.py").write_text(
            "from gwflow import Task, shell, task_template\n"
            "@task_template\n"
            "def mapping(inputs=()):\n"
            "    task = Task(inputs=inputs)\n"
            "    target = task.target('compute', inputs=inputs, outputs=['out.txt'])\n"
            "    target << 'printf result > out.txt'\n"
            "    task.retain('result', source=target.output('out.txt'), path='out.txt')\n"
            "    return task\n"
        )
        (self.work / "workflow.py").write_text(
            "from gwflow import Workflow\n"
            "from library import mapping\n"
            "gwf = Workflow()\n"
            "a = gwf.task(mapping(), key='A')\n"
            "gwf.task(mapping(), alias='remapping', key='B')\n"
            "gwf.task(mapping(), alias='mapping', key='C')\n"
            "gwf.task(mapping())\n"
        )

    def test_default_groups_by_factory_and_effective_prefix(self):
        output = self.cli("status")
        self.assertIn("4 of 4 Tasks selected", output)
        self.assertIn("4 pending", output)
        self.assertRegex(output, r"Group\s+Reusable\s+Other states")
        self.assertRegex(output, r"(?m)^mapping\s+0/3\s+3 pending$")
        self.assertRegex(output, r"(?m)^remapping\s+0/1\s+1 pending$")
        self.assertNotIn("mapping__A", output)
        self.assertNotIn("Targets completed", output)

    def test_tree_keeps_distinct_implementations_in_dependency_order(self):
        (self.work / "second.py").write_text((self.work / "library.py").read_text())
        (self.work / "workflow.py").write_text(
            "from gwflow import Workflow\n"
            "from library import mapping\n"
            "from second import mapping as other\n"
            "gwf = Workflow()\n"
            "gwf.task(mapping(), key='A')\n"
            "source = gwf.task(mapping(), alias='source')\n"
            "gwf.task(mapping([source.outputs['result']]), alias='mapping', key='B')\n"
            "gwf.task(other(), key='C')\n"
            "gwf.task(other(), key='D')\n"
            "gwf.task(mapping(), alias='mapping__nested', key='E')\n")
        tree = self.cli("status", "--tree")
        self.assertEqual(re.findall(r"(?m)^(?:[|`]- )?(?:\[group\] )?(\S+) +(?:pending +)?0/\d+", tree), [
            "source", "mapping@library.mapping", "mapping__A", "mapping__B",
            "mapping@second.mapping", "mapping__C", "mapping__D", "mapping__nested__E",
        ])
        formatted = self.terminal_cli("status", "--tree", "--static", width=40, no_color=True).stdout
        self.assertIn("[group] mapping@library.mapping", formatted)
        self.assertIn("└─ mapping__B", formatted)
        self.assertEqual(formatted.count("0/2 reusable"), 2)

    def test_dependency_through_a_different_sibling_prevents_only_the_conflicting_group(self):
        (self.work / "workflow.py").write_text(
            "from gwflow import Workflow\n"
            "from library import mapping\n"
            "gwf = Workflow()\n"
            "first = gwf.task(mapping(), key='first')\n"
            "middle = gwf.task(mapping([first.outputs['result']]), alias='bridge', key='A')\n"
            "bridge = gwf.task(mapping([middle.outputs['result']]), alias='bridge', key='B')\n"
            "gwf.task(mapping([bridge.outputs['result']]), key='last')\n"
            "gwf.task(mapping(), alias='independent', key='A')\n"
            "gwf.task(mapping(), alias='independent', key='B')\n")
        tree = self.cli("status", "--tree")
        self.assertNotIn("[group] mapping", tree)
        self.assertRegex(tree, r"\[group\] bridge\s+0/2\s+0/2 reusable")
        self.assertLess(tree.index("mapping__first"), tree.index("[group] bridge"))
        self.assertLess(tree.index("bridge__B"), tree.index("mapping__last"))
        self.assertRegex(tree, r"\[group\] independent\s+0/2\s+0/2 reusable")
        overview = self.cli("status", "--grouped")
        self.assertRegex(overview, r"(?m)^mapping\s+0/2\s+2 pending.*0/2\b")

    def test_selected_group_follows_its_producer_even_through_an_unselected_task(self):
        (self.work / "workflow.py").write_text(
            "from gwflow import Workflow\n"
            "from library import mapping\n"
            "gwf = Workflow()\n"
            "gwf.task(mapping(), key='first')\n"
            "source = gwf.task(mapping(), alias='source')\n"
            "bridge = gwf.task(mapping([source.outputs['result']]), alias='bridge')\n"
            "gwf.task(mapping([bridge.outputs['result']]), key='last')\n")
        tree = self.cli("status", "--tree", "mapping__*", "source")
        self.assertNotIn("bridge", tree)
        self.assertLess(tree.index("source"), tree.index("[group] mapping"))

    def test_selected_child_orders_its_context_branch_after_the_producer_group(self):
        (self.work / "workflow.py").write_text(
            "from gwflow import CompositeTask, Workflow, task_template\n"
            "from library import mapping\n"
            "@task_template\n"
            "def Outer(source):\n"
            "    task = CompositeTask(inputs=[source])\n"
            "    task.task(mapping([source]), alias='reader')\n"
            "    return task\n"
            "gwf = Workflow()\n"
            "first = gwf.task(mapping(), key='first')\n"
            "gwf.task(Outer(first.outputs['result']))\n"
            "source = gwf.task(mapping(), alias='source')\n"
            "gwf.task(mapping([source.outputs['result']]), key='last')\n")
        tree = self.cli("status", "--tree", "mapping__*", "Outer/reader", "source")
        self.assertLess(tree.index("source"), tree.index("[group] mapping"))
        self.assertLess(tree.index("mapping__last"), tree.index("Outer (context)"))
        self.assertIn("Outer/reader", tree)

    def test_explicit_views_preserve_whole_task_progress_and_details_win(self):
        for options in (("*",), ("--details",), ("*", "--details")):
            with self.subTest(options=options):
                output = self.cli("status", *options)
                self.assertIn("4 of 4 Tasks selected", output)
                for name in ("mapping__A", "remapping__B", "mapping__C", "mapping"):
                    self.assertRegex(output, rf"(?m)^{name}\s+pending\s+0/1")
                self.assertNotIn("Reusable", output)
                self.assertEqual(output.count("[preparation]"), 4 if "--details" in options else 0)
        output = self.cli("status", "mapping__A")
        self.assertNotIn("[preparation]", output)
        self.assertIn("1 of 4 Tasks selected", output)

    def test_full_workflow_qualification_and_group_order_survive_filtering(self):
        (self.work / "second.py").write_text((self.work / "library.py").read_text())
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() +
                            "from second import mapping as other\n"
                            "gwf.task(other(), key='D')\n")
        self.run_complete()
        environment = self.inject(job_states={"mapping__A__compute": "FAILED"})
        # Reuse is authoritative even if a backend reports stale failures.
        output = self.cli("-b", "recovery_fixture", "status", env=environment)
        self.assertRegex(output, r"(?m)^mapping@library.mapping\s+3/3$")
        self.assertRegex(output, r"(?m)^remapping\s+1/1$")
        self.assertRegex(output, r"(?m)^mapping@second.mapping\s+1/1$")
        (self.work / "results/mapping__C/out.txt").unlink()
        (self.work / "results/remapping__B/out.txt").unlink()
        output = self.cli("status", "--status", "repairable")
        self.assertIn("Showing 2 of 5 selected Tasks", output)
        self.assertRegex(output, r"(?m)^mapping@library.mapping\s+2/3\s+1 repairable; 1 Task matches the filter$")
        self.assertRegex(output, r"(?m)^remapping\s+0/1\s+1 repairable; 1 Task matches the filter$")
        self.assertLess(output.index("mapping@library.mapping"), output.index("remapping"))
        self.assertNotIn("mapping@second.mapping", output)
        empty = self.cli("status", "--status", "failed")
        self.assertIn("Showing 0 of 5 selected Tasks", empty)
        self.assertIn("No Tasks match the filter", empty)
        self.assertNotIn("mapping@", empty)

    def test_exact_active_phases_roll_up_only_in_overview(self):
        self.run_complete()
        for local, state in (("gwflow_prepare", "preparing"), ("compute", "running"),
                             ("gwflow_complete", "finishing")):
            with self.subTest(state=state):
                environment = self.inject(running_prefix="mapping__A__" + local, record_status=True)
                before = self.snapshot()
                record = self.work / "backend-observations.jsonl"
                baseline = None
                for options in ((), ("*",), ("--details",), ("--status", state)):
                    record.unlink(missing_ok=True)
                    output = self.cli("-b", "recovery_fixture", "status", *options, env=environment)
                    if "*" in options or "--details" in options:
                        completed = 0 if local == "compute" else 1
                        self.assertRegex(output, rf"(?m)^mapping__A\s+{state}\s+{completed}/1")
                        self.assertNotIn("1 active", output)
                    else:
                        self.assertIn("1 active", output)
                        self.assertNotIn(state, output)
                    if baseline is None:
                        baseline = record.read_text().splitlines()
                    self.assertEqual(record.read_text().splitlines(), baseline)
                    self.assertEqual(self.snapshot(), before)
        environment = self.inject(queued_prefix="mapping__A__compute")
        output = self.cli("-b", "recovery_fixture", "status", env=environment)
        self.assertRegex(output, r"(?m)^mapping\s+2/3\s+1 queued$")
        self.assertNotIn("active", output)
        self.cli("status", "--status", "active", success=False)

    def test_overview_decorates_counts_and_preserves_plain_output(self):
        self.run_complete()
        environment = self.inject(running_prefix="mapping__A__compute",
                                  queued_prefix="remapping__B__compute", record_status=True)
        environment.update(TERM="xterm-256color", PYTHONIOENCODING="utf-8")
        before = self.snapshot()
        record = self.work / "backend-observations.jsonl"
        record.unlink(missing_ok=True)
        redirected = self.cli("-b", "recovery_fixture", "status", env=environment)
        observations = record.read_text().splitlines()
        for width in (40, 100):
            for color in ("--use-color", "--no-color"):
                with self.subTest(width=width, color=color):
                    record.unlink()
                    raw = self.terminal_cli("-b", "recovery_fixture", "status",
                                            width=width, env=environment, no_color=color == "--no-color").stdout
                    output = re.sub(r"\x1b\[[0-9;]*m", "", raw)
                    words = " ".join(output.split())
                    for label in ("▶ 1 active", "◷ 1 queued", "✓ 2 reusable", "✓ 2/3"):
                        self.assertIn(label, words)
                    self.assertIn("mapping", output)
                    self.assertIn("remapping", output)
                    self.assertTrue(all(len(line) <= width for line in output.splitlines()
                                        if not line.startswith("  gwflow ")), output)
                    if color == "--use-color":
                        for style in ("32", "34", "36"):
                            self.assertIn(f"\x1b[{style}m", raw)
                    else:
                        self.assertNotIn("\x1b[", raw)
                    self.assertEqual(record.read_text().splitlines(), observations)
                    self.assertEqual(self.snapshot(), before)
        plain = self.terminal_cli("-b", "recovery_fixture", "status", "--plain",
                                  env=environment, no_color=False).stdout
        ascii_output = self.terminal_cli("-b", "recovery_fixture", "status",
                                         env={**environment, "PYTHONIOENCODING": "ascii"}, no_color=False).stdout
        dumb = self.terminal_cli("-b", "recovery_fixture", "status",
                                 env={**environment, "TERM": "dumb"}, no_color=False).stdout
        for output in (redirected, plain, ascii_output, dumb):
            self.assertNotRegex(output, "[✓▶◷]|\x1b\\[")
            self.assertIn("1 active", output)
            self.assertIn("1 queued", output)
            self.assertIn("2 reusable", output)
            self.assertRegex(output, r"(?m)^mapping\s+2/3\s+1 active$")
            self.assertRegex(output, r"(?m)^remapping\s+0/1\s+1 queued$")

    def test_repair_and_deferred_groups_keep_required_reminder(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() +
                            "gwf.task(mapping([a.outputs['result']]), alias='consumer')\n")
        self.run_complete()
        (self.work / "results/mapping__A/out.txt").unlink()
        output = self.cli("status")
        self.assertRegex(output, r"(?m)^mapping\s+2/3\s+1 repairable$")
        self.assertRegex(output, r"(?m)^consumer\s+0/1\s+1 deferred$")
        self.assertIn("Task consumer: run again after upstream result recovery", output)

    def test_blocked_failed_and_canceled_each_count_one_primary_state(self):
        test_graphs.TaskGraphTests.configure_workflow(self, right_command="exit 8")
        self.cli("run")
        self.settle()
        environment = self.inject(running_prefix="sample__left")
        output = self.cli("-b", "recovery_fixture", "status", env=environment)
        self.assertRegex(output, r"(?m)^sample\s+0/1\s+1 failed$")
        self.assertNotIn("active", output)
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace(
            "outputs=['same.txt'])", "outputs=['same.txt'], image='missing.sif')", 1))
        output = self.cli("status")
        self.assertRegex(output, r"(?m)^sample\s+0/1\s+1 blocked$")
        self.assertIn("Workflow blocked", output)
        output = self.cli("status", "*")
        self.assertRegex(output, r"(?m)^sample\s+blocked\s+\?/3")
        # A separate rejected computation has no checked completion evidence.
        self.configure_workflow()
        self.cli("-b", "recovery_fixture", "run",
                 env=self.inject(reject_prefix="mapping__A__compute"), success=False)
        self.settle()
        environment = self.inject(job_states={"mapping__A__compute": "CANCELLED"})
        output = self.cli("-b", "recovery_fixture", "status", "--status", "canceled", env=environment)
        self.assertIn("Showing 1 of 4 selected Tasks", output)
        self.assertRegex(output, r"(?m)^mapping\s+1/3\s+1 canceled, 1 pending; 1 Task matches the filter$")

    def test_forty_five_tasks_form_three_group_rows(self):
        (self.work / "workflow.py").write_text(
            "from gwflow import Workflow\n"
            "from library import mapping\n"
            "gwf = Workflow()\n"
            "gwf.task(mapping(), alias='prepare_reference')\n"
            "for index in range(24):\n"
            "    gwf.task(mapping(), alias='duplex_mapping', key=f'sample_{index:02}')\n"
            "for index in range(20):\n"
            "    gwf.task(mapping(), alias='mutect2_calling', key=f'sample_{index:02}')\n"
        )
        output = self.cli("status")
        self.assertIn("45 of 45 Tasks selected", output)
        self.assertEqual(re.findall(r"(?m)^(\S+)\s+0/\d+\s+\d+ pending$", output),
                         ["prepare_reference", "duplex_mapping", "mutect2_calling"])

    def test_explicit_task_selection_uses_rows_even_for_grouped_implementations(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() +
                            "definition = mapping([a.outputs['result']])\n"
                            "definition.targets['compute'].group = 'report'\n"
                            "gwf.task(definition, alias='consumer')\n")
        output = self.cli("status", "mapping*", "--status", "pending")
        self.assertIn("3 of 5 Tasks selected", output)
        self.assertIn("Targets completed", output)
        self.assertNotIn("Reusable", output)
        output = self.cli("status", "consumer", "--status", "pending")
        self.assertIn("1 of 5 Tasks selected", output)
        self.assertRegex(output, r"(?m)^consumer\s+pending\s+0/1")
        self.assertNotRegex(output, r"(?m)^mapping__A\s")
