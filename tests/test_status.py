"""Readable managed status through the installed CLI and local backend."""

import re
import shlex

from support import TASK_FACTORY, LocalBackendTestCase
import test_fresh
import test_graphs


class ManagedStatusTests(LocalBackendTestCase):
    workers = 1
    configure_workflow = test_graphs.TaskGraphTests.configure_workflow
    settle = test_graphs.TaskGraphTests.settle
    inject = test_fresh.FreshAttemptTests.inject

    def test_six_of_eight_targets_complete_after_preparation(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace(
            "gwf.task(task,", "for index in range(5):\n"
            "    extra = task.target(f'extra{index}', inputs=[], outputs=['out'])\n"
            "    extra << 'touch out'\n"
            "gwf.task(task,"))
        self.run_complete()
        env = self.inject(job_states={"sample__extra3": "RUNNING", "sample__extra4": "SUBMITTED"})
        result = self.terminal_cli("-b", "recovery_fixture", "status", "sample", "--static",
                                   env=env, no_color=True, width=140)
        self.assertRegex(result.stdout, r"running\s+6/8 \[❯{13}›{5}\]")

    def test_details_nest_targets_in_one_table_without_diagnostics(self):
        test_fresh.FreshAttemptTests.configure_workflow(self)
        output = self.cli_result("status", "--details").stdout
        self.assertRegex(output, r"Task\s+Target\s+State\s+Targets completed\s+Detail")
        self.assertEqual(output.count("Targets completed"), 1)
        self.assertIn("3 of 3 Tasks selected\n3 pending", output)
        sections = re.split(r"^[abc]\s+pending\s+0/1\s*$", output, flags=re.MULTILINE)
        self.assertEqual(len(sections), 4)
        for owner, section in zip("abc", sections[1:]):
            jobs = re.findall(r"^\s+([|`]-) (.+?)\s+(pending)\s*$", section, re.MULTILINE)
            self.assertEqual(jobs, [("|-", f"{owner}__gwflow_prepare [preparation]", "pending"),
                                    ("|-", f"{owner}__compute", "pending"),
                                    ("`-", f"{owner}__gwflow_complete [completion]", "pending")])
        for label in ("Details for Task", "Next action:", "Reason:", "Attempt:",
                      "Workspace:", "Results:", "Backend job:", "Log stderr:"):
            self.assertNotIn(label, output)
        explanation = self.cli_result("run", "--dry-run", "--details").stdout
        self.assertIn("Next action: Run", explanation)
        self.assertIn("Attempt:", explanation)

    def test_expanded_terminal_and_plain_tables_keep_targets_beside_states(self):
        for width in (60, 80, 110, 140):
            for color, options, branch in (("--no-color", (), "├─"), ("--use-color", (), "├─"),
                                           ("--no-color", ("--plain",), "|-")):
                with self.subTest(width=width, color=color, options=options):
                    output = self.terminal_cli("status", "--details", *options, width=width, no_color=color == "--no-color").stdout
                    text = re.sub(r"\x1b\[[0-9;]*m", "", output)
                    if width >= 110 or (options and width >= 80):
                        self.assertRegex(text, r"Task\s+Target\s+State\s+Targets completed")
                    else:
                        self.assertIn("State: pending", text)
                        self.assertIn("Targets completed: 0/3", text)
                    self.assertRegex(text, re.escape(branch) + r" sample__left\s+(?:State: )?pending")
                    self.assertLess(text.index("sample"), text.index("[preparation]"))
                    self.assertIn("[completion]", text)
                    self.assertNotIn("Attempt:", text)
                    if color == "--no-color":
                        self.assertNotIn("\x1b[", output)
                    else:
                        self.assertIn("\x1b[", output)

    def test_expanded_long_public_names_are_always_intact(self):
        name = "left_" + "X" * 100 + "_tail"
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("'left'", repr(name)))
        for options in ((), ("--plain",)):
            with self.subTest(options=options):
                complete = self.terminal_cli("status", "--details", *options, width=100, no_color=True).stdout
                self.assertNotIn("…", complete)
                self.assertIn("sample__" + name, complete)
                self.assertIn("pending", complete)
                self.assertIn("_tail", complete)
                self.assertEqual(complete.count("X"), 100)
        redirected = self.cli_result("status", "--details").stdout
        self.assertIn(name, redirected)
        self.assertNotIn("…", redirected)

    def test_task_rows_are_compact_and_details_expand_public_names(self):
        output = self.cli("status", "*")
        self.assertIn("Targets completed", output)
        self.assertRegex(output, r"(?m)^sample\s+pending\s+0/3")
        self.assertIn("1 of 1 Tasks selected", output)
        self.assertIn("1 pending", output)
        self.assertNotIn("left", output)
        self.assertNotIn("next:", output)
        selected = self.cli("status", "sample", "--details")
        for name in ("[preparation]", "left", "right", "join", "[completion]"):
            self.assertRegex(selected, re.escape(name) + r"\s+pending")
        self.assertLess(selected.index("[preparation]"), selected.index("left"))
        self.assertLess(selected.index("join"), selected.index("[completion]"))
        self.assertNotIn("Attempt:", selected)
        self.assertRegex(self.cli("status", "sample", "--details"), r"\[preparation\]\s+pending")

    def test_failed_task_stays_compact_and_matches_primary_filter_before_retry(self):
        self.configure_workflow(right_command="exit 8")
        self.cli("run")
        self.settle()
        output = self.cli("status", "*", "--status", "failed")
        self.assertRegex(output, r"(?m)^sample\s+failed\s+1/3\s+.*retry available")
        self.assertNotIn("right", output)
        self.assertIn("1 failed", output)
        self.assertNotIn("Attempt:", output)
        self.assertNotIn("__gwflow_", output)
        details = self.cli("status", "--details")
        self.assertRegex(details, r"right\s+failed")
        self.assertNotIn("Backend job:", details)
        explanation = self.cli("run", "--dry-run", "--details")
        self.assertIn("Next action: Retry", explanation)
        for label in ("Reason:", "Attempt:", "Workspace:", "Backend job:", "Log stderr:"):
            self.assertIn(label, explanation)

    def test_active_targets_distinguish_running_and_submitted(self):
        held, release = self.work / "held", self.work / "release"
        self.configure_workflow(left_command=(
            f"touch {shlex.quote(str(held))}; while [ ! -e {shlex.quote(str(release))} ]; "
            "do sleep 0.025; done; printf left > same.txt"
        ))
        self.cli("run")
        self.wait_for(held.exists)
        try:
            output = self.cli("status", "*")
            self.assertRegex(output, r"(?m)^sample\s+running")
            self.assertNotIn("left", output)
            self.assertIn("1 running", output)
            self.assertIn("1 job running", output)
            selected = self.cli("status", "sample", "--details", "--status", "running")
            self.assertRegex(selected, r"right\s+queued")
            self.assertIn("left", selected)
            self.assertIn("join", selected)
            self.assertNotIn("sample", self.cli("status", "*", "--status", "failed"))
        finally:
            release.touch()
        self.finish()

    def test_terminal_color_and_plain_output_keep_the_same_status_information(self):
        decorated = self.terminal_cli("status", "*", no_color=False).stdout
        self.assertIn("\x1b[", decorated)
        self.assertNotRegex(decorated, "[╭○━]")
        self.assertIn("0/3", decorated)
        monochrome = self.terminal_cli("status", "*", no_color=True).stdout
        self.assertNotIn("\x1b[", monochrome)
        self.assertNotRegex(monochrome, "[╭○━]")
        plain = self.terminal_cli("status", "*", "--plain", no_color=False).stdout
        redirected = self.cli_result("status", "*").stdout
        for output in (plain, redirected):
            self.assertNotIn("\x1b[", output)
            self.assertNotRegex(output, "[╭○━]")
            self.assertRegex(output, r"(?m)^sample\s+pending\s+0/3")
        self.assertEqual(re.sub(r"\x1b\[[0-9;]*m", "", decorated), monochrome)
        self.assertRegex(monochrome, r"0/3 \[›+\]")
        self.assertEqual(" ".join(plain.split()),
                         " ".join(re.sub(r" \[›+\]", "", monochrome).split()))

    def test_retired_filters_reject_and_valid_state_filters_can_be_empty(self):
        for option, value in (("--format", "tree"), ("--format", "default"),
                              ("--group", "map*"), ("--endpoints", None), ("--instances", None)):
            arguments = (option, value) if value else (option,)
            self.assertIn("No such option", self.cli("status", *arguments, success=False))
        self.assertIn("Unmatched Task selectors", self.cli("status", "absent*", success=False))
        for options in ((), ("--details",)):
            output = self.cli("status", "sample", "--status", "failed", *options)
            self.assertIn("0 of 1 Tasks selected", output)
            self.assertIn("No Tasks selected", output)

    def test_reuse_after_cleanup_does_not_display_failed_or_pending_targets(self):
        self.run_complete()
        self.cli("clean", "--delete")
        output = self.cli("status", "*")
        self.assertRegex(output, r"(?m)^sample\s+reusable\s+3/3\s+work cleaned")
        self.assertNotIn("left", output)
        expanded = self.cli("status", "sample", "--details")
        self.assertRegex(expanded, r"left\s+completed")
        self.assertNotIn("failed", expanded)
        self.assertIn("1 reusable", output)

    def test_selected_tasks_exclude_upstream_rows_and_fresh_work_hides_old_completion(self):
        test_fresh.FreshAttemptTests.configure_workflow(self)
        output = self.cli("status", "b", "c")
        self.assertNotRegex(output, r"(?m)^a\s")
        self.assertRegex(output, r"(?m)^b\s")
        self.assertRegex(output, r"(?m)^c\s")
        self.assertIn("2 of 3 Tasks selected", output)
        self.configure(use_spec_hashes=True)
        self.run_complete()
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("printf a", "printf changed"))
        output = self.cli("status", "a", "--details")
        self.assertRegex(output, r"(?m)^a\s+pending\s+0/1\s+fresh attempt required")
        self.assertRegex(output, r"compute\s+pending")
        self.assertNotIn("reusable", output)

    def test_repair_reopens_completion_and_deferral_keeps_prior_progress(self):
        test_fresh.FreshAttemptTests.configure_workflow(self)
        self.run_complete()
        (self.work / "results/a/result.txt").unlink()
        output = self.cli("status", "*")
        self.assertRegex(output, r"(?m)^a\s+repairable\s+1/1")
        self.assertRegex(output, r"(?m)^b\s+reusable\s+1/1")
        self.assertRegex(output, r"(?m)^c\s+deferred\s+1/1\s+run again after upstream result recovery")
        self.assertIn("1 repairable, 1 reusable, 1 deferred", output)
        self.assertIn("1 of 3 Tasks selected\n1 deferred", self.cli("status", "*", "--status", "deferred"))

    def test_observed_lifecycle_execution_and_queues_determine_primary_phase(self):
        self.run_complete()
        for local, state in (("gwflow_prepare", "preparing"), ("left", "running"),
                             ("gwflow_complete", "finishing")):
            with self.subTest(local=local):
                completed = 2 if local == "left" else 3
                output = self.cli("-b", "recovery_fixture", "status", "*",
                                  env=self.inject(running_prefix="sample__" + local))
                self.assertRegex(output, rf"(?m)^sample\s+{state}\s+{completed}/3")
                self.assertIn(f"1 {state}", output)
                output = self.cli("-b", "recovery_fixture", "status", "*",
                                  env=self.inject(queued_prefix="sample__" + local))
                self.assertRegex(output, rf"(?m)^sample\s+queued\s+{completed}/3")
                self.assertIn("1 queued", output)
                self.assertNotIn("1 active", output)

    def test_known_fresh_progress_stays_zero_when_a_consumer_blocks_replacement(self):
        test_fresh.FreshAttemptTests.configure_workflow(self)
        self.configure(use_spec_hashes=True)
        self.run_complete()
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("printf a", "printf updated"))
        output = self.cli("-b", "recovery_fixture", "status", "*",
                          env=self.inject(queued_prefix="c__compute"))
        self.assertRegex(output, r"(?m)^a\s+blocked\s+0/1\s+.*fresh attempt required")
        self.assertNotIn("progress unavailable", output)

    def test_fresh_blocked_by_own_running_work_keeps_activity_visible(self):
        held, release = self.work / "held", self.work / "release"
        self.configure(use_spec_hashes=True)
        self.configure_workflow(left_command=(
            f"touch {shlex.quote(str(held))}; while [ ! -e {shlex.quote(str(release))} ]; "
            "do sleep 0.025; done; printf left > same.txt"
        ))
        self.cli("run")
        self.wait_for(held.exists)
        try:
            workflow = self.work / "workflow.py"
            original = workflow.read_text()
            for before, after in (("printf left", "printf updated"), ("'left'", "'renamed'")):
                with self.subTest(change=before):
                    workflow.write_text(original.replace(before, after))
                    output = self.cli("status", "*")
                    self.assertRegex(output, r"(?m)^sample\s+blocked\s+0/3")
                    self.assertIn("fresh attempt required; 1 job still running", output)
                    self.assertNotIn("1 active", output)
        finally:
            release.touch()
        self.finish()

    def test_missing_image_has_unknown_progress_with_declared_denominator(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace(
            "outputs=['same.txt'])", "outputs=['same.txt'], image='missing.sif')", 1))
        output = self.cli("status", "*")
        self.assertRegex(output, r"(?m)^sample\s+blocked\s+\?/3")
        self.assertIn("progress not assessed: image unavailable", output)

    def test_failure_and_blockage_take_precedence_over_running_jobs(self):
        self.configure_workflow(right_command="exit 8")
        self.cli("run")
        self.settle()
        output = self.cli("-b", "recovery_fixture", "status", "*",
                          env=self.inject(running_prefix="sample__left"))
        self.assertRegex(output, r"(?m)^sample\s+failed\s+0/3")
        self.assertIn("1 job still running", output)
        self.assertIn("1 failed", output)
        self.assertNotIn("1 active", output)
        env = self.inject(running_prefix="sample__join")
        output = self.cli("-b", "recovery_fixture", "status", "*", env=env)
        self.assertRegex(output, r"(?m)^sample\s+blocked\s+1/3")
        self.assertIn("2 jobs failed; 1 job still running", output)
        self.assertIn("1 blocked", output)
        self.assertIn("0 of 1 Tasks selected", self.cli(
            "-b", "recovery_fixture", "status", "*", "--status", "failed", env=env))

    def test_canceled_submission_remains_distinct_from_failure(self):
        self.cli("-b", "recovery_fixture", "run", env=self.inject(reject_prefix="sample__left"), success=False)
        self.finish()
        env = self.inject(job_states={"sample__left": "CANCELLED"})
        output = self.cli("-b", "recovery_fixture", "status", "*", "--status", "canceled", env=env)
        self.assertRegex(output, r"(?m)^sample\s+canceled\s+0/3")
        self.assertIn("1 job canceled", output)
        self.assertNotIn("1 failed", output)

    def test_canceled_task_keeps_running_sibling_visible_without_double_counting(self):
        held, release = self.work / "held", self.work / "release"
        self.configure_workflow(left_command=(
            f"touch {shlex.quote(str(held))}; while [ ! -e {shlex.quote(str(release))} ]; "
            "do sleep 0.025; done; printf left > same.txt"
        ))
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().split("join = task.target")[0] +
                            "task.retain('left', source=left.output('same.txt'), path='result.txt')\n"
                            "gwf.task(task, alias='sample')\n")
        self.cli("run")
        self.wait_for(held.exists)
        try:
            environment = self.inject(job_states={"sample__right": "CANCELLED"})
            output = self.cli_result("-b", "recovery_fixture", "status", "*", env=environment).stdout
            self.assertRegex(output, r"(?m)^sample\s+canceled\s+0/2")
            self.assertIn("1 of 1 Tasks selected\n1 canceled", output)
            self.assertIn("1 job canceled; 1 job still running", output)
            self.assertNotIn("1 active", output)
            self.assertNotIn("1 failed", output)
            selected = self.cli_result("-b", "recovery_fixture", "status", "sample", "--details",
                                       "--status", "canceled", env=environment).stdout
            self.assertRegex(selected, r"(?m)^sample\s+canceled\s+0/2")
            for name, state in (("[preparation]", "completed"), ("left", "running"),
                                ("right", "canceled"), ("[completion]", "queued")):
                self.assertRegex(selected, re.escape(name) + r"\s+" + state)
            for state in ("failed", "running", "queued"):
                output = self.cli_result("-b", "recovery_fixture", "status", "*", "--status", state,
                                         env=environment).stdout
                self.assertIn("0 of 1 Tasks selected", output)
        finally:
            release.touch()
        self.finish()

    def test_dependency_order_uses_declaration_order_for_eligible_ties(self):
        (self.work / "workflow.py").write_text(
            TASK_FACTORY + "from gwflow import Task, Workflow\n"
            "from gwflow.authoring.workflow import RetainedOutput\n"
            "gwf = Workflow()\n"
            "for name in ('z_independent', 'consumer', 'source', 'a_independent'):\n"
            "    inputs = [RetainedOutput(gwf, 'source', 'value')] if name == 'consumer' else []\n"
            "    task = empty_task(inputs=inputs)\n"
            "    target = task.target('compute', inputs=inputs, outputs=['out.txt'])\n"
            "    target << 'touch out.txt'\n"
            "    task.retain('value', source=target.output('out.txt'), path='out.txt')\n"
            "    gwf.task(task, alias=name)\n"
        )
        for command in (("status", "*",), ("run", "--dry-run"), ("run",)):
            with self.subTest(command=command):
                output = self.cli_result(*command).stdout
                pattern = r"^(\S+)\s+\w+\s+\d+/\d+" if command[0] == "status" else r"^Task (\S+)"
                names = re.findall(pattern, output, re.MULTILINE)
                self.assertEqual(names, ["z_independent", "source", "consumer", "a_independent"])
        self.finish()
