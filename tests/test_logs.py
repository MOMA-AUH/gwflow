"""Task log discovery and individual streams through the installed CLI."""

import json
import os
import re
import select
import shlex
import shutil
import subprocess
import sys

from gwf.log_storage import get_log_paths

from support import FIXTURES, TASK_FACTORY, LocalBackendTestCase
from terminal_session import TerminalSession
import test_graphs
import test_inspection
import test_registry_images


class TaskLogTests(LocalBackendTestCase):
    configure_workflow = test_graphs.TaskGraphTests.configure_workflow
    settle = test_graphs.TaskGraphTests.settle
    inject = test_graphs.TaskGraphTests.inject
    snapshot = test_inspection.LifecycleInspectionTests.snapshot

    def alternate_workflow(self):
        directory = self.make_workdir()
        workflow = directory / "workflow.py"
        shutil.copyfile(self.work / workflow.name, workflow)
        shutil.copyfile(self.work / ".gwfconf.json", directory / ".gwfconf.json")
        self.start_worker(working_dir=directory)
        return workflow

    def assert_log_bytes(self, expected, *args):
        with self.subTest(args=args):
            result = subprocess.run([self.executable, *args, "--no-pager"],
                                    cwd=self.work, capture_output=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, expected)

    def test_shared_store_entries_read_logs_from_the_admitting_scheduler_after_retry(self):
        data = self.work / "data"
        data.mkdir()
        fail = self.work / "fail"
        fail.touch()
        self.configure_workflow(working_dir=data, right_command=(
            f"if test -f {shlex.quote(str(fail))}; then echo first-out; echo first-err >&2; exit 1; fi; "
            r"printf 'retry-out\377\r\n'; printf 'retry-err\000' >&2; printf right > same.txt"))
        original = self.work / "workflow.py"
        alternate = self.alternate_workflow()
        self.cli("run")
        self.settle()
        first = re.search(r"sample__right: failed; submission (\S+)", self.cli("logs", "sample", "--details")).group(1)
        self.assertIn("first-out", self.cli("logs", "sample__right", "--no-pager"))
        fail.unlink()
        self.cli("run")
        self.settle()
        self.assertEqual((data / "results/sample/result.txt").read_text(), "leftright")
        index = self.cli("logs", "sample")
        self.assertEqual(index.count("stdout: available; stderr: available"), 5, index)
        details = self.cli("logs", "sample", "--details")
        current = re.search(r"sample__right: complete; submission (\S+)", details).group(1)
        self.assertNotEqual(first, current)
        preview = self.cli("run", "--dry-run", "--details")
        for entry in (original, alternate):
            details = self.cli("--file", entry, "logs", "sample", "--details")
            history = self.cli("--file", entry, "logs", "sample", "--history", "--details")
            for stream, option, marker in (("stdout", (), b"out"), ("stderr", ("--stderr",), b"err")):
                for selector, submission in (("sample__right", current), (current, current), (first, first)):
                    path = get_log_paths(self.work, submission)[stream == "stderr"]
                    self.assertIn(f"Path: {path}", history)
                    contents = path.read_bytes()
                    self.assertIn((b"first-" if submission == first else b"retry-") + marker, contents)
                    self.assert_log_bytes(contents, "--file", entry, "logs", selector, *option)
                path = get_log_paths(self.work, current)[stream == "stderr"]
                self.assertIn(f"{stream}: available\n      Path: {path}", details)
                self.assertIn(f"Log {stream}: {path}", preview)

    def test_alternate_log_inspection_preserves_missing_streams_and_submission_authority(self):
        self.configure_workflow(working_dir=self.work)
        alternate = self.alternate_workflow()
        self.assertIn("no recorded work", self.cli("--file", alternate, "logs", "sample", "--details"))
        # Slurm records the directory in store ownership, not in each intent.
        env = test_graphs.TaskGraphTests.slurm_environment(self)
        self.cli("-b", "slurm", "run", env={**env, "GWFLOW_TEST_SLURM_TRACE_LOGS": "1"})
        self.finish()
        index = self.cli("logs", "sample", "--details")
        submission = re.search(r"sample__left: complete; submission ([^\s;]+)", index).group(1)
        stdout, stderr = get_log_paths(self.work, submission)
        stderr.unlink()
        foreign = get_log_paths(alternate.parent, submission)[1]
        foreign.parent.mkdir(parents=True, exist_ok=True)
        foreign.write_bytes(b"other scheduler")
        before = self.snapshot()

        for entry in (self.work / "workflow.py", alternate):
            details = self.cli("--file", entry, "logs", "sample", "--details")
            self.assertIn(f"stdout: available\n      Path: {stdout}", details)
            self.assertIn(f"stderr: missing\n      Path: {stderr}", details)
            missing = self.cli_result("--file", entry, "logs", submission, "--stderr", "--no-pager", success=False)
            self.assertEqual(missing.stdout, "")
            self.assertIn(str(stderr), missing.stderr)
        refused = self.cli("--file", alternate, "run", "--force", success=False)
        self.assertIn(f"Use a workflow file in the recorded scheduler directory: {self.work}", refused)
        self.assertNoSubmissions(refused)
        self.assertEqual(before, self.snapshot())

    def test_local_logs_from_before_scheduler_ownership_use_the_submission_directory(self):
        self.configure_workflow(working_dir=self.work, left_command="echo old-out; echo old-err >&2; printf left > same.txt")
        alternate = self.alternate_workflow()
        self.run_complete()
        # Older stores recorded the local scheduler in each Submission before
        # they also recorded the directory that can submit for the store.
        authority = self.work / ".gwf/gwflow/scheduler.json"
        authority.unlink()
        details = self.cli("logs", "sample", "--details")
        submission = re.search(r"sample__left: complete; submission (\S+)", details).group(1)
        details = self.cli("--file", alternate, "logs", "sample", "--details")
        for stream, options, marker in (("stdout", (), b"old-out"), ("stderr", ("--stderr",), b"old-err")):
            path = get_log_paths(self.work, submission)[stream == "stderr"]
            self.assertIn(f"{stream}: available\n      Path: {path}", details)
            contents = path.read_bytes()
            self.assertIn(marker, contents)
            for selector in ("sample__left", submission):
                self.assert_log_bytes(contents, "--file", alternate, "logs", selector, *options)
        self.assertFalse(authority.exists())

    def test_public_streams_follow_each_workflows_current_submission(self):
        fail = self.work / "fail-first"
        fail.touch()
        for name, command in (
                ("first", f"if test -f {shlex.quote(str(fail))}; then "
                          "echo first-out; echo first-err >&2; exit 1; fi; "
                          "echo retry-out; echo retry-err >&2; printf right > same.txt"),
                ("second", "echo second-out; echo second-err >&2; printf right > same.txt")):
            store = self.work / name
            store.mkdir()
            self.configure_workflow(working_dir=store, right_command=command)
            (self.work / "workflow.py").rename(self.work / f"{name}.py")

        public = "sample__right"

        def assert_streams(workflow, selector, marker):
            for options, suffix in (((), "out"), (("--stderr",), "err")):
                with self.subTest(workflow=workflow, selector=selector, stream=suffix):
                    output = self.cli_result("--file", workflow, "logs", selector, *options, "--no-pager").stdout
                    self.assertIn(f"{marker}-{suffix}", output.splitlines())

        self.cli("--file", "first.py", "run")
        self.settle()
        first = self.cli("--file", "first.py", "logs", "sample", "--details")
        original = re.search(r"sample__right: failed; submission (\S+)", first).group(1)
        for stream, options in (("stdout", ()), ("stderr", ("--stderr",))):
            missing = self.cli_result("--file", "second.py", "logs", public, *options, "--no-pager", success=False)
            self.assertEqual(missing.stdout, "")
            self.assertIn(f"{stream} unavailable", missing.stderr)

        self.cli("--file", "second.py", "run")
        self.settle()
        assert_streams("first.py", public, "first")
        assert_streams("second.py", public, "second")
        fail.unlink()
        self.cli("--file", "first.py", "run")
        self.settle()
        assert_streams("first.py", public, "retry")
        assert_streams("first.py", original, "first")
        assert_streams("second.py", public, "second")

    def test_long_alias_refuses_the_entire_plan_before_replacing_results(self):
        self.run_complete()
        before = self.snapshot()
        alias = "a" * max(180, os.pathconf(self.work, "PC_NAME_MAX") - 75)
        with (self.work / "workflow.py").open("a") as workflow:
            workflow.write(f"gwf.task(task, alias={alias!r})\n")
        self.assertIn("sample", self.cli("status", "--static", "*"))
        for options in (("--dry-run",), ()):
            with self.subTest(options=options):
                output = self.cli("run", "--force", *options, success=False)
                self.assertIn(alias, output)
                self.assertIn("log filename", output)
                self.assertIn("alias", output)
                self.assertNoSubmissions(output)
                self.assertEqual(before, self.snapshot())

    def test_long_local_target_at_log_filename_boundary(self):
        limit = os.pathconf(self.work, "PC_NAME_MAX")
        # sample__1__ and the two UUIDs with their separators and .stdout use 86 bytes.
        local = "t" * (limit - 86)
        workflow = self.work / "workflow.py"
        declaration = (TASK_FACTORY + "from gwflow import Workflow\n"
                       "gwf = Workflow()\n"
                       "task = empty_task(inputs=[])\n"
                       "target = task.target({name!r}, inputs=[], outputs=['out'])\n"
                       "target << 'echo stdout-marker; echo stderr-marker >&2; echo done > out'\n"
                       "task.retain('out', source=target.output('out'), path='out')\n"
                       "gwf.task(task, alias='sample', key='1')\n")
        workflow.write_text(declaration.format(name=local + "x"))
        for options in (("--dry-run",), ()):
            error = self.cli("run", *options, success=False)
            self.assertIn(f"sample__1__{local}x", error)
            self.assertIn("Instance key", error)
            self.assertIn("local target name", error)

        workflow.write_text(declaration.format(name=local))
        self.run_complete()
        self.assertEqual((self.work / "results/sample__1/out").read_text(), "done\n")
        public = f"sample__1__{local}"
        index = self.cli("logs", "sample__1", "--details")
        submission = re.search(rf"  {public}: [^;]+; submission (\S+)", index).group(1)
        self.assertEqual(len(submission + ".stdout"), limit)
        for options, marker in (((), "stdout-marker"), (("--stderr",), "stderr-marker")):
            stream = self.cli("logs", public, *options, "--no-pager")
            self.assertIn(marker, stream)
            self.assertEqual(stream, self.cli("logs", submission, *options, "--no-pager"))

    def test_preview_checks_log_limits_in_existing_hash_directories(self):
        shard = self.work / ".gwf/logs/a/b"
        shard.mkdir(parents=True, exist_ok=True)
        # Model a mounted log directory with a smaller filename limit.
        (self.work / "sitecustomize.py").write_text(
            "import os\n"
            "pathconf = os.pathconf\n"
            "def log_pathconf(path, name):\n"
            f"    if os.fspath(path) == {str(shard)!r} and name == 'PC_NAME_MAX':\n"
            "        return 90\n"
            "    return pathconf(path, name)\n"
            "os.pathconf = log_pathconf\n"
        )
        error = self.cli("run", "--dry-run", success=False, env={**os.environ, "PYTHONPATH": str(self.work)})
        self.assertIn("log filename", error)
        self.assertIn("90 bytes", error)

    def assert_frontend_available(self):
        result = subprocess.run([self.executable, "status", "--static"], cwd=self.work,
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("sample", result.stdout)

    def test_open_pager_allows_another_frontend_command(self):
        self.configure_workflow(left_command="echo selected-output; printf left > same.txt")
        self.run_complete()
        pager = self.work / "pager.py"
        pager.write_text(
            "import sys\n"
            "print(sys.stdin.read(), flush=True)\n"
            "print('PAGER READY', flush=True)\n"
            "with open('/dev/tty') as terminal:\n"
            "    terminal.readline()\n"
        )
        session = TerminalSession([self.executable, "logs", "sample__left"], cwd=self.work,
                                  env={"PAGER": shlex.join([sys.executable, str(pager)])})
        self.addCleanup(session.close)
        try:
            session.wait_for("PAGER READY")
            self.assertIn("selected-output", session.text)
            self.assertIsNone(session.process.poll())
            self.assert_frontend_available()
            self.assertIsNone(session.process.poll())
        finally:
            session.send("\n")
        self.assertEqual(session.finish(), 0, session.text)

    def test_blocked_nonpaged_output_allows_another_frontend_command(self):
        self.run_complete()
        contents = "selected-output\n" * 100000
        get_log_paths(self.work, "sample__left")[0].write_text(contents)
        with subprocess.Popen([self.executable, "logs", "sample__left", "--no-pager"],
                              cwd=self.work, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
            try:
                self.assertTrue(select.select([process.stdout], [], [], 20)[0], "No log output")
                self.assertIsNone(process.poll())
                self.assert_frontend_available()
                self.assertIsNone(process.poll())
            finally:
                output, errors = process.communicate(timeout=30)
        self.assertEqual(process.returncode, 0, errors.decode())
        self.assertEqual(output.decode(), contents)

    def test_nonpaged_output_preserves_selected_log_bytes(self):
        self.run_complete()
        paths = get_log_paths(self.work, "sample__left")
        for options, path in zip(((), ("--stderr",)), paths, strict=True):
            for contents in (b"", b"last line", b"line\n", b"one\r\ntwo\r\n",
                             b"\x1b[31mred\x1b[0m", b"\xff\x00"):
                with self.subTest(options=options, contents=contents):
                    path.write_bytes(contents)
                    self.assert_log_bytes(contents, "logs", "sample__left", *options)

    def test_noisy_workflow_keeps_nonpaged_job_stdout_clean(self):
        self.run_complete()
        public = "sample__left"
        index = self.cli("logs", "sample", "--details")
        submission = re.search(r"sample__left: complete; submission (\S+)", index).group(1)
        with (self.work / "workflow.py").open("a") as workflow:
            workflow.write("\nimport subprocess\nprint('loaded sample sheet')\n"
                           "subprocess.run(['echo', 'loaded from child'], check=True)\n")

        for options, path in zip(((), ("--stderr",)), get_log_paths(self.work, submission), strict=True):
            for contents in (b"\xff\x00\r\nZ", b"", None):
                if contents is None:
                    path.unlink()
                else:
                    path.write_bytes(contents)
                for selector in (public, submission):
                    with self.subTest(options=options, contents=contents, selector=selector):
                        result = subprocess.run([self.executable, "logs", selector, *options, "--no-pager"],
                                                cwd=self.work, capture_output=True, timeout=20)
                        if contents is None:
                            self.assertNotEqual(result.returncode, 0)
                            self.assertIn(b"No such file", result.stderr)
                            self.assertEqual(result.stdout, b"")
                        else:
                            self.assertEqual(result.returncode, 0, result.stderr)
                            self.assertEqual(result.stdout, contents)
                        self.assertIn(b"loaded sample sheet", result.stderr)
                        self.assertIn(b"loaded from child", result.stderr)

    def test_nonpaged_log_excludes_startup_and_shutdown_diagnostics(self):
        self.run_complete()
        environment = self.state_backend({})
        with (self.work / "state_backend.py").open("a") as plugin:
            plugin.write("\nprint('backend loaded')\n")
        with (self.work / "workflow.py").open("a") as workflow:
            workflow.write("\nimport atexit\natexit.register(print, 'workflow shutdown')\n")
        get_log_paths(self.work, "sample__left")[0].write_text("selected bytes")
        result = self.cli_result("logs", "sample__left", "--no-pager", env=environment)
        self.assertEqual(result.stdout, "selected bytes")
        self.assertIn("backend loaded", result.stderr)
        self.assertIn("workflow shutdown", result.stderr)

    def test_nonpaged_log_memory_stays_bounded_as_file_grows(self):
        self.run_complete()
        # Measure a single CLI child's peak RSS (KiB on Linux) in each fresh parent.
        measure = (
            "import resource, subprocess, sys\n"
            "with open('saved.log', 'wb') as saved:\n"
            "    subprocess.run(sys.argv[1:], stdout=saved, check=True)\n"
            "print(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)\n"
        )
        peaks = []
        for size_mib in (1, 64):
            size = size_mib * 1024 * 1024
            with get_log_paths(self.work, "sample__left")[0].open("wb") as stream:
                stream.truncate(size)
            result = subprocess.run([sys.executable, "-c", measure, self.executable, "logs",
                                     "sample__left", "--no-pager"], cwd=self.work,
                                    capture_output=True, text=True, timeout=60)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((self.work / "saved.log").stat().st_size, size)
            peaks.append(int(result.stdout))
        self.assertGreater(min(peaks), 0)
        self.assertLess(peaks[1] - peaks[0], 16 * 1024, peaks)

    def test_slow_log_open_keeps_public_and_exact_submissions_pinned_across_retry(self):
        label = self.work / "label"
        command = f"cat {shlex.quote(str(label))}; cat {shlex.quote(str(label))} >&2; exit 8"
        self.configure_workflow(right_command=command)
        shutil.copy(FIXTURES / "log_open_gate.py", self.work / "sitecustomize.py")
        held, release = self.work / "log-open-held", self.work / "log-open-release"
        for exact in (False, True):
            for stderr in (False, True):
                with self.subTest(exact=exact, stderr=stderr):
                    label.write_text("original-submission\n")
                    self.cli("run")
                    self.settle()
                    index = self.cli("logs", "sample", "--details")
                    submission = re.search(r"gwflow logs (sample__right__\S+)", index).group(1)
                    selector = submission if exact else "sample__right"
                    options = ["--stderr"] if stderr else []
                    environment = {**os.environ, "PYTHONPATH": str(self.work),
                                   "LOG_OPEN_STREAM": ".stderr" if stderr else ".stdout"}
                    held.unlink(missing_ok=True)
                    release.unlink(missing_ok=True)
                    with subprocess.Popen([self.executable, "logs", selector, *options, "--no-pager"],
                                          cwd=self.work, env=environment, text=True,
                                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
                        try:
                            self.wait_for(held.exists)
                            self.assert_frontend_available()
                            label.write_text("replacement-submission\n")
                            self.cli("run")
                            self.settle()
                            latest = self.cli("logs", "sample__right", *options, "--no-pager")
                            self.assertIn("replacement-submission", latest)
                            self.assertIsNone(process.poll())
                        finally:
                            release.touch()
                            output, errors = process.communicate(timeout=30)
                    self.assertEqual(process.returncode, 0, errors)
                    self.assertIn("original-submission", output)
                    self.assertNotIn("replacement-submission", output)
                    self.assertEqual(self.cli_result("logs", submission, *options, "--no-pager").stdout, output)

    def test_missing_public_log_does_not_select_a_later_submission(self):
        shutil.copy(FIXTURES / "log_open_gate.py", self.work / "sitecustomize.py")
        held, release = self.work / "log-open-held", self.work / "log-open-release"
        environment = {**os.environ, "PYTHONPATH": str(self.work), "LOG_OPEN_STREAM": ".stdout"}
        with subprocess.Popen([self.executable, "logs", "sample__right", "--no-pager"],
                              cwd=self.work, env=environment, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
            try:
                self.wait_for(lambda: held.exists() or process.poll() is not None)
                self.run_complete()
            finally:
                release.touch()
                output, errors = process.communicate(timeout=30)
        self.assertNotEqual(process.returncode, 0, output + errors)
        self.assertIn("stdout unavailable", errors)
        self.assertNotIn("Traceback", errors)

    def test_current_index_orders_failures_and_provides_readable_stream_commands(self):
        self.configure_workflow(right_command="echo job-output; echo job-error >&2; exit 8")
        self.cli("run")
        self.settle()
        before = self.snapshot()
        output = self.cli("logs", "sample")
        self.assertIn("Task sample: current attempt", output)
        self.assertNotRegex(output, r"[0-9a-f]{32}")
        self.assertNotIn("Backend job:", output)
        self.assertNotIn(str(self.work), output)
        self.assertLess(output.index("sample__right"), output.index("sample__left"))
        for name in ("right", "left", "join", "gwflow_prepare", "gwflow_complete"):
            self.assertIn(f"sample__{name}", output)
        self.assertIn("failed", output)
        self.assertIn("complete", output)
        self.assertIn("stdout: available", output)
        self.assertIn("stderr: available", output)
        self.assertIn("gwflow run sample --dry-run --details", output)
        self.assertNotIn("job-output", output)
        rows = [line for line in output.splitlines() if line.startswith("  sample__")]
        self.assertEqual(len(rows), 5)
        self.assertTrue(all("stdout:" in line and "stderr:" in line for line in rows), output)
        self.assertIn("Public job names follow the current submission", output)
        self.assertIn("exact submission names keep the same log after a retry", output)
        public = [shlex.split(line.strip()) for line in output.splitlines()
                  if line.strip().startswith("gwflow logs sample__right ")]
        self.assertEqual(len(public), 2, output)
        self.assertIn("gwflow logs sample --details", output)
        details = self.cli("logs", "sample", "--details")
        self.assertRegex(details, r"Task sample.*attempt [0-9a-f]{32}")
        self.assertIn("Backend:", details)
        self.assertIn("Backend job:", details)
        commands = [shlex.split(line.strip()) for line in details.splitlines()
                    if line.strip().startswith("gwflow logs sample__right__")]
        self.assertEqual(len(commands), 2, details)
        for command in commands:
            stream_name = "stderr" if "--stderr" in command else "stdout"
            self.assertIn(str(get_log_paths(self.work, command[2])[stream_name == "stderr"]), details)
            stream = self.cli(*command[1:])
            self.assertIn("job-error" if "--stderr" in command else "job-output", stream)
            public_command = next(item for item in public if ("--stderr" in item) == ("--stderr" in command))
            self.assertEqual(self.cli(*public_command[1:]), stream)
            self.assertNotIn("Task sample:", stream)
        self.assertEqual(self.snapshot(), before)

    def test_cancelled_and_timed_out_jobs_keep_both_partial_streams(self):
        for reason in ("cancelled", "timed-out"):
            with self.subTest(reason=reason):
                command = f"echo {reason}-output; echo {reason}-error >&2; while :; do sleep 0.025; done"
                self.configure_workflow(right_command=command)
                if reason == "timed-out":
                    workflow = self.work / "workflow.py"
                    workflow.write_text(workflow.read_text().replace(
                        "right = task.target('right', inputs=[], outputs=['same.txt'])",
                        "right = task.target('right', inputs=[], outputs=['same.txt'], walltime='00:00:08')"))
                self.cli("run")
                # Wait for execution-runner flushing. The gated cancellation case
                # must still be active; the short timeout may already have expired.
                for options, content in (((), reason + "-output"), (("--stderr",), reason + "-error")):
                    def visible():
                        result = subprocess.run([self.executable, "logs", "sample__right", *options, "--no-pager"],
                                                cwd=self.work, capture_output=True, text=True, timeout=10)
                        return result.returncode == 0 and content in result.stdout
                    self.wait_for(visible)
                if reason == "cancelled":
                    self.assertIn("1 active", self.cli("status", "--plain"))
                    self.cli("cancel", "sample")
                self.settle()
                index = self.cli("logs", "sample", "--details")
                submission = re.search(r"sample__right: [^;]+; submission (\S+)", index).group(1)
                self.assertIn("sample__right: " + ("cancelled" if reason == "cancelled" else "failed"), index)
                for selector in ("sample__right", submission):
                    self.assertIn(reason + "-output", self.cli("logs", selector, "--no-pager"))
                    self.assertIn(reason + "-error", self.cli("logs", selector, "--stderr", "--no-pager"))
                self.assertFalse((self.work / "results/sample/result.txt").exists())

    def test_scheduler_outage_and_missing_streams_preserve_recorded_evidence(self):
        self.configure_workflow(right_command="echo readable-output; echo readable-error >&2; exit 8")
        self.cli("run")
        self.settle()
        index = self.cli("logs", "sample", "--details")
        submission = re.search(r"gwflow logs (sample__right__\S+)", index).group(1)
        get_log_paths(self.work, submission)[1].unlink()
        before = self.snapshot()
        environment = self.inject(fail_status_prefix="sample__left")
        output = self.cli("-b", "recovery_fixture", "logs", "sample", env=environment)
        self.assertIn("live state unavailable", output)
        self.assertIn("sample__right: failed", output)
        self.assertIn("stdout: available", output)
        self.assertIn("stderr: missing", output)
        self.assertIn("readable-output", self.cli("-b", "recovery_fixture", "logs", submission,
                                                  "--no-pager", env=environment))
        error = self.cli("logs", submission, "--stderr", "--no-pager", success=False)
        self.assertIn("No such file", error)
        self.assertNotIn("Traceback", error)
        get_log_paths(self.work, submission)[0].unlink()
        self.assertIn("stdout: missing", self.cli("logs", "sample"))
        self.assertIn("No such file", self.cli("logs", submission, "--no-pager", success=False))
        # An unavailable backend connection also leaves disk evidence readable.
        self.stop_worker(self.worker)
        output = self.cli("logs", "sample", "--details")
        self.assertIn("live state unavailable", output)
        self.assertIn(submission, output)
        self.assertEqual(self.snapshot(), before)

    def test_details_requires_task_index_and_keeps_owner_and_command_context(self):
        self.configure_workflow(left_command="echo exact-output; echo exact-error >&2; printf left > same.txt")
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("alias='sample'", "alias='sample', key='two'")
                            .replace("task.target('left'", "task.target('left__part'"))
        self.run_complete()
        workflow.write_text(workflow.read_text() + "custom = gwf\n")
        workflow.rename(self.work / "custom flow.py")
        options = ("--file", "custom flow.py:custom", "--backend", "local")
        index = self.cli(*options, "logs", "sample__two", "--details")
        submission = re.search(r"sample__two__left__part: complete; submission (\S+)", index).group(1)
        self.cli(*options, "run", "sample__two", "--force")
        self.finish()
        for removed in (False, True):
            if removed:
                (self.work / "custom flow.py").write_text("from gwflow import Workflow\ncustom = Workflow()\n")
            before = self.snapshot()
            for selector in ("sample__two__left__part", submission):
                for stream in ((), ("--stderr",)):
                    with self.subTest(removed=removed, selector=selector, stream=stream):
                        result = self.cli_result(*options, "logs", selector, "--details", *stream,
                                                 "--no-pager", success=False)
                        self.assertEqual(result.returncode, 2)
                        self.assertEqual(result.stdout, "")
                        self.assertIn("--details requires a Task index", result.stderr)
                        self.assertIn(shlex.join(["gwflow", *options, "logs", "sample__two", "--details"]), result.stderr)
                        self.assertIn(shlex.join(["gwflow", *options, "logs", selector, *stream, "--no-pager"]), result.stderr)
                        raw = self.cli(*options, "logs", selector, *stream, "--no-pager")
                        self.assertIn("exact-error" if stream else "exact-output", raw)
                        self.assertNotIn("Task sample", raw)
            self.assertEqual(self.snapshot(), before)

    def test_narrow_terminal_and_redirected_indexes_preserve_complete_names_and_receipts(self):
        name = "long_" + "sample_" * 14 + "last"
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("alias='sample'", f"alias={name!r}"))
        self.run_complete()
        first = self.cli("logs", name, "--details")
        submission = re.search(r"; submission (\S+)", first).group(1)
        self.cli("run", name, "--force")
        self.finish()
        for options in ((), ("--details",), ("--history",), ("--history", "--details")):
            with self.subTest(options=options):
                redirected = self.cli_result("logs", name, *options).stdout
                narrow = self.terminal_cli("logs", name, *options, width=40).stdout
                self.assertEqual(narrow, redirected)
                self.assertIn(name + "__gwflow_complete", narrow)
                self.assertNotIn("\x1b", narrow)
                self.assertNotIn("…", narrow)
                if "--history" in options:
                    self.assertIn(submission, narrow)
                if "--details" in options:
                    self.assertIn(str(self.work / ".gwf/logs"), narrow)

    def test_current_public_job_owner_wins_over_historical_name_overlap(self):
        self.configure_workflow(left_command="echo old-log; printf left > same.txt")
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("alias='sample'", "alias='a__b'"))
        self.run_complete()
        old = self.cli("logs", "a__b", "--details")
        submission = re.search(r"a__b__left: complete; submission (\S+)", old).group(1)
        # Change source size so same-tick rewrites invalidate Python's bytecode cache.
        self.configure_workflow(left_command="echo new-owner-log; printf left > same.txt")
        workflow.write_text(workflow.read_text().replace("alias='sample'", "alias='a'")
                            .replace("task.target('left'", "task.target('b__left'"))
        self.run_complete()
        for removed in (False, True):
            if removed:
                workflow.write_text("from gwflow import Workflow\ngwf = Workflow()\n")
            for selector, owner, content in (("a__b__left", "a", "new-owner-log"), (submission, "a__b", "old-log")):
                with self.subTest(removed=removed, selector=selector):
                    error = self.cli("logs", selector, "--details", success=False)
                    self.assertIn(f"Use gwflow logs {owner} --details", error)
                    self.assertIn(content, self.cli("logs", selector, "--no-pager"))

        get_log_paths(self.work, "a__b__left")[0].unlink()
        ambiguous = self.cli("logs", "a__b__left", "--no-pager", success=False)
        command = "gwflow logs a a__b --history --details"
        self.assertIn(command, ambiguous)
        self.assertIn(submission, self.cli(*shlex.split(command)[1:]))

    def test_combined_index_flags_keep_owner_and_raw_stream_guidance(self):
        self.run_complete()
        result = self.cli_result("logs", "sample__left", "--history", "--details", "--stderr",
                                 "--no-pager", success=False)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertIn("Use gwflow logs sample --history --details", result.stderr)
        self.assertIn("Read the stream with gwflow logs sample__left --stderr --no-pager", result.stderr)

    def test_exact_submission_owner_survives_a_new_overlapping_public_declaration(self):
        self.configure_workflow(left_command="echo original-log; printf left > same.txt")
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("alias='sample'", "alias='a__b'"))
        self.run_complete()
        index = self.cli("logs", "a__b", "--details")
        submission = re.search(r"a__b__left: complete; submission (\S+)", index).group(1)
        self.configure_workflow()
        workflow.write_text(workflow.read_text().replace("alias='sample'", "alias='a'")
                            .replace("task.target('left'", f"task.target({submission.removeprefix('a__')!r}"))
        error = self.cli("logs", submission, "--details", success=False)
        self.assertIn("Use gwflow logs a__b --details", error)
        self.assertIn("original-log", self.cli("logs", submission, "--no-pager"))

    def test_individual_streams_keep_pager_and_no_pager_behavior(self):
        self.configure_workflow(left_command="echo pager-output; echo pager-error >&2; printf left > same.txt")
        self.run_complete()
        pager = self.work / "capture pager.py"
        pager.write_text("import sys\nfrom pathlib import Path\n"
                         "Path('paged-stream.txt').write_text(sys.stdin.read())\n"
                         "print('PAGER_FINISHED')\n")
        environment = {"PAGER": shlex.join([sys.executable, str(pager)])}
        capture = self.work / "paged-stream.txt"
        paths = get_log_paths(self.work, "sample__left")
        for stream, path in zip(((), ("--stderr",)), paths, strict=True):
            contents = path.read_text()
            for no_pager in (False, True):
                with self.subTest(stream=stream, no_pager=no_pager):
                    capture.unlink(missing_ok=True)
                    options = ("--no-pager",) if no_pager else ()
                    session = TerminalSession([self.executable, "logs", "sample__left", *stream, *options],
                                              cwd=self.work, env=environment)
                    try:
                        self.assertEqual(session.finish(), 0, session.text)
                        if no_pager:
                            self.assertFalse(capture.exists())
                            self.assertIn("pager-error" if stream else "pager-output", session.text)
                        else:
                            self.assertEqual(capture.read_text(), contents + "\n")
                            self.assertIn("PAGER_FINISHED", session.text)
                        self.assertNotIn("Task sample:", session.text)
                    finally:
                        session.close()

    def test_indexes_select_declared_and_removed_tasks_and_validate_every_selector(self):
        self.run_complete()
        workflow = self.work / "workflow.py"
        workflow.write_text(
            "from gwflow import Task, Workflow, task_template\n"
            "@task_template\n"
            "def empty():\n"
            "    return Task(inputs=[])\n"
            "gwf = Workflow()\n"
            "gwf.task(empty(), alias='batch', key='one')\n"
            "gwf.task(empty(), alias='batch', key='two')\n")
        before = self.snapshot()
        for selectors, expected in (
                ((), ["batch__one", "batch__two", "sample"]),
                (("sample", "batch__one"), ["batch__one", "sample"]),
                (("batch__*", "batch__one"), ["batch__one", "batch__two"]),
                (("sample", "sample"), ["sample"])):
            with self.subTest(selectors=selectors):
                output = self.cli("logs", *selectors, "--no-pager")
                self.assertEqual(re.findall(r"(?m)^Task (\S+):", output), expected)
                if "sample" in expected:
                    self.assertIn("no longer declared", output)
                    self.assertIn("Restore", output)
                    self.assertNotIn("gwflow run sample", output)
                if "batch__one" in expected:
                    self.assertIn("Task batch__one: no recorded work", output)
        error = self.cli("logs", "sample", "absent*", "batch", "empty", "sample__left", success=False)
        self.assertIn("Unmatched Task selectors", error)
        for selector in ("absent*", "batch", "empty", "sample__left"):
            self.assertIn(repr(selector), error)
        self.assertNotIn("Task sample:", error)
        for selectors in ((), ("sample",), ("batch__*",)):
            error = self.cli("logs", *selectors, "--stderr", success=False)
            self.assertIn("individual job", error)
        self.assertEqual(self.snapshot(), before)

    def test_stalled_worker_connection_falls_back_to_recorded_logs(self):
        self.run_complete()
        before = self.snapshot()
        output = self.cli("-b", "recovery_fixture", "logs", "sample",
                          env=self.inject(stall_connection=True))
        self.assertIn("live state unavailable: scheduler observation timed out", output)
        self.assertIn("sample__left: complete", output)
        self.assertIn("stdout: available", output)
        self.assertEqual(self.snapshot(), before)

    def test_retained_public_and_historical_submission_names_cannot_ambiguously_select_a_task(self):
        self.configure_workflow(left_command="echo old-left-log; printf left > same.txt")
        self.run_complete()
        first = self.cli("logs", "sample", "--details")
        submission = re.search(r"gwflow logs (sample__left__\S+)", first).group(1)
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("task.target('left'", "task.target('renamed'"))
        self.cli("run", "sample", "--force")
        self.finish()
        self.assertNotIn(submission, self.cli("logs", "sample"))
        self.assertIn("old-left-log", self.cli("logs", submission, "--no-pager"))
        self.cli("clean", "--delete")
        before = self.snapshot()
        for ambiguous in ("sample__left", submission):
            workflow.write_text(
                "from gwflow import Task, Workflow, task_template\n"
                "@task_template\n"
                "def empty():\n"
                "    return Task(inputs=[])\n"
                f"gwf = Workflow()\ngwf.task(empty(), alias={ambiguous!r})\n")
            for selectors in ((ambiguous,), ("*",), ()):
                for options in ((), ("--history",)):
                    with self.subTest(ambiguous=ambiguous, selectors=selectors, options=options):
                        error = self.cli("logs", *selectors, *options, success=False)
                        self.assertIn("ambiguous", error.lower())
                        self.assertIn(ambiguous, error)
            self.cli("logs", "sample__right", "--no-pager")
        error = self.cli("logs", "unknown_task", success=False)
        self.assertIn("Unmatched Task selectors", error)
        self.assertEqual(self.snapshot(), before)

    def test_index_commands_preserve_explicit_workflow_and_backend_options(self):
        self.run_complete()
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() + "custom = gwf\n")
        workflow.rename(self.work / "custom flow.py")
        options = ("--file", "custom flow.py:custom", "--backend", "local")
        output = self.cli(*options, "logs", "sample")
        command = shlex.split(next(line.strip() for line in output.splitlines()
                                  if line.strip().startswith("gwflow ")))
        self.assertEqual(command[1:5], list(options[:4]))
        self.cli(*command[1:])
        preview = shlex.split(next(line.split("Next action and reason: ")[1] for line in output.splitlines()
                                  if "Next action and reason:" in line))
        self.assertIn("Reuse", self.cli(*preview[1:]))

    def test_failed_preparation_and_completion_jobs_appear_first(self):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"crash_before_execution": True}))
        for local in ("gwflow_prepare", "gwflow_complete"):
            with self.subTest(local=local):
                environment = self.inject(job_fault=f"sample__{local}")
                self.cli("-b", "recovery_fixture", "run", "sample", "--force", env=environment)
                self.settle()
                before = self.snapshot()
                output = self.cli("logs", "sample")
                jobs = re.findall(r"(?m)^  (sample__\S+):", output)
                self.assertEqual(jobs[0], f"sample__{local}")
                self.assertIn(f"sample__{local}: failed", output)
                self.cli("logs", f"sample__{local}", "--no-pager")
                self.assertEqual(self.snapshot(), before)

    def test_available_live_states_distinguish_queued_and_running_jobs(self):
        self.run_complete()
        before = self.snapshot()
        environment = self.inject(job_states={"sample__left": "RUNNING", "sample__right": "SUBMITTED"})
        output = self.cli("-b", "recovery_fixture", "logs", "sample", env=environment)
        self.assertIn("sample__left: running", output)
        self.assertIn("sample__right: queued", output)
        self.assertEqual(self.snapshot(), before)


class LogImageInspectionTests(test_registry_images.RegistryTestCase):
    def test_logs_do_not_acquire_images_or_plan_a_future_run(self):
        self.run_complete()
        first = self.cli("logs", "sample", "--details")
        old_submission = re.search(r"gwflow logs (sample__compute__\S+)", first).group(1)
        self.cli("run", "sample", "--force")
        self.finish()
        before = self.snapshot()
        pulls = self.calls("pull")
        self.configure_workflow("docker://example.org/tools/unavailable:new")
        self.options(fail=True)
        index = self.cli("logs", "sample", "--details")
        submission = re.search(r"gwflow logs (sample__compute__\S+)", index).group(1)
        self.cli("logs", submission, "--no-pager")
        self.cli("logs", "sample__compute", "--stderr", "--no-pager")
        self.assertEqual(self.calls("pull"), pulls)
        self.assertEqual(self.snapshot(), before)
        self.assertNotIn(old_submission, index)
        history = self.cli("logs", "sample", "--history")
        self.assertIn(old_submission, history)
        self.cli("logs", old_submission, "--no-pager")
        self.assertEqual(self.calls("pull"), pulls)
        self.assertEqual(self.snapshot(), before)
        preview = self.cli("run", "sample", "--dry-run", "--details", success=False)
        self.assertIn("fixture registry unavailable", preview)


class TaskLogHistoryTests(LocalBackendTestCase):
    configure_workflow = test_graphs.TaskGraphTests.configure_workflow
    settle = test_graphs.TaskGraphTests.settle
    inject = test_graphs.TaskGraphTests.inject
    snapshot = test_inspection.LifecycleInspectionTests.snapshot

    @staticmethod
    def submissions(index):
        return re.findall(r"; submission (\S+)", index)

    def test_previous_attempt_without_submissions_remains_visible(self):
        interrupted = subprocess.run([
            sys.executable, str(FIXTURES / "frontend_fault.py"), str(self.work), "after_ready", "sample", "run",
        ], cwd=self.work, capture_output=True, text=True, timeout=30)
        self.assertEqual(interrupted.returncode, 93, interrupted.stdout + interrupted.stderr)
        current = self.cli("logs", "sample", "--details")
        previous = re.search(r"attempt ([0-9a-f]{32})", current).group(1)
        self.assertIn("submission not submitted", current)
        self.cli("run", "sample", "--force")
        self.finish()
        before = self.snapshot()
        self.assertNotIn(previous, self.cli("logs", "sample"))
        history = self.cli("logs", "sample", "--history")
        self.assertIn("Historical attempt " + previous, history)
        self.assertIn("No recorded submissions", history)
        self.assertEqual(self.snapshot(), before)

    def test_history_requires_task_index_mode(self):
        self.run_complete()
        index = self.cli("logs", "sample", "--details")
        submission = re.search(r"gwflow logs (sample__left__\S+)", index).group(1)
        self.cli("run", "sample", "--force")
        self.finish()
        before = self.snapshot()
        for selector in ("sample__left", submission):
            with self.subTest(selector=selector):
                error = self.cli("logs", selector, "--history", "--no-pager", success=False)
                self.assertIn("--history requires a Task index", error)
                self.cli("logs", selector, "--no-pager")
        error = self.cli("logs", "sample", "--history", "--stderr", success=False)
        self.assertIn("--stderr requires one exact individual job", error)
        self.assertEqual(self.snapshot(), before)

    def test_history_selects_removed_and_unstarted_tasks_with_every_selector_validated(self):
        self.run_complete()
        first = self.cli("logs", "sample", "--details")
        previous = re.search(r"attempt ([0-9a-f]{32})", first).group(1)
        self.cli("run", "sample", "--force")
        self.finish()
        (self.work / "workflow.py").write_text(
            "from gwflow import Task, Workflow, task_template\n"
            "@task_template\n"
            "def empty():\n"
            "    return Task(inputs=[])\n"
            "gwf = Workflow()\n"
            "gwf.task(empty(), alias='batch', key='one')\n"
            "gwf.task(empty(), alias='batch', key='two')\n")
        before = self.snapshot()
        for selectors, expected in (
                ((), ["batch__one", "batch__two", "sample"]),
                (("sample", "batch__one"), ["batch__one", "sample"]),
                (("sam*", "batch__*", "sample"), ["batch__one", "batch__two", "sample"]),
                (("batch__one",), ["batch__one"])):
            with self.subTest(selectors=selectors):
                output = self.cli("logs", *selectors, "--history")
                self.assertEqual(re.findall(r"(?m)^Task (\S+):", output), expected)
                self.assertIn("Task batch__one: no recorded work", output)
                if "sample" in expected:
                    self.assertIn("no longer declared", output)
                    self.assertIn("Historical attempt " + previous, output)
                    self.assertIn("Restore", output)
                    self.assertNotIn("gwflow run sample", output)
                else:
                    self.assertNotIn(previous, output)
        error = self.cli("logs", "sample", "missing*", "batch", "--history", success=False)
        self.assertIn("Unmatched Task selectors", error)
        self.assertIn("'missing*'", error)
        self.assertIn("'batch'", error)
        self.assertNotIn("Task sample:", error)
        self.assertEqual(self.snapshot(), before)

    def test_history_marks_resolved_lifecycle_failures(self):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"crash_before_execution": True}))
        for local in ("gwflow_prepare", "gwflow_complete"):
            with self.subTest(local=local):
                environment = self.inject(job_fault=f"sample__{local}")
                self.cli("-b", "recovery_fixture", "run", "sample", "--force", env=environment)
                self.settle()
                failed = self.cli("logs", "sample", "--details")
                previous = re.search(r"attempt ([0-9a-f]{32})", failed).group(1)
                submission = re.search(rf"sample__{local}: failed; submission (\S+)", failed).group(1)
                self.cli("run", "sample", "--force")
                self.settle()
                self.assertIn("Reuse", self.cli("run", "--dry-run"))
                before = self.snapshot()
                current = self.cli("logs", "sample", "--details")
                self.assertNotIn(submission, current)
                self.assertNotIn(": failed", current)
                history = self.cli("logs", "sample", "--history")
                self.assertIn("Historical attempt " + previous, history)
                self.assertIn(f"sample__{local}: failed (historical); submission {submission}", history)
                command = next(shlex.split(line.strip()) for line in history.splitlines()
                               if line.strip().startswith("gwflow logs " + submission))
                self.cli(*command[1:])
                self.assertEqual(self.snapshot(), before)

    def test_expired_scheduler_history_and_missing_old_streams_remain_inspectable(self):
        self.configure_workflow(left_command="echo old-log; printf left > same.txt")
        self.run_complete()
        first = self.cli("logs", "sample", "--details")
        submission = re.search(r"gwflow logs (sample__left__\S+)", first).group(1)
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("task.target('left'", "task.target('renamed'"))
        self.cli("run", "sample", "--force")
        self.finish()
        before = self.snapshot()
        environment = self.inject(fail_status_prefix="sample__left")
        current = self.cli("-b", "recovery_fixture", "logs", "sample", env=environment)
        self.assertNotIn("live state unavailable", current)
        history = self.cli("-b", "recovery_fixture", "logs", "sample", "--history", env=environment)
        self.assertIn("live state unavailable", history)
        self.assertIn(submission, history)
        command = next(shlex.split(line.strip()) for line in history.splitlines()
                       if "logs " + submission in line and "--stderr" not in line)
        self.assertIn("old-log", self.cli(*command[1:], env=environment))
        environment = self.inject(job_states={"sample__left": "UNKNOWN"})
        history = self.cli("-b", "recovery_fixture", "logs", "sample", "--history", env=environment)
        self.assertIn(f"sample__left: complete (historical); submission {submission}; live state unavailable", history)
        for stream in ("stderr", "stdout"):
            get_log_paths(self.work, submission)[stream == "stderr"].unlink()
            history = self.cli("logs", "sample", "--history")
            entry = next(section for section in history.split("    sample__") if submission in section)
            self.assertIn(stream + ": missing", entry)
        self.assertIn("No such file", self.cli("logs", submission, "--no-pager", success=False))
        self.assertEqual(self.snapshot(), before)

    def test_history_distinguishes_retry_submissions_and_previous_attempts_after_cleanup(self):
        failing = self.work / "fail-right"
        failing.touch()
        self.configure_workflow(right_command=(
            "echo right-log; echo right-error >&2; "
            f"if [ -e {shlex.quote(str(failing))} ]; then exit 8; fi; printf right > same.txt"))
        self.cli("run")
        self.settle()
        first = self.cli("logs", "sample", "--details")
        attempt = re.search(r"attempt ([0-9a-f]{32})", first).group(1)
        original = set(self.submissions(first))
        failed = re.search(r"sample__right: failed; submission (\S+)", first).group(1)
        failing.unlink()
        self.cli("run")
        self.settle()
        self.assertIn("Reuse", self.cli("run", "--dry-run"))
        current = self.cli("logs", "sample", "--details")
        retried = set(self.submissions(current))
        self.assertIn(attempt, current)
        self.assertNotIn(failed, current)
        before = self.snapshot()
        history = self.cli("logs", "sample", "--history", "--details")
        present, earlier = history.split("Historical submissions in current attempt " + attempt)
        self.assertEqual(set(self.submissions(present)), retried)
        self.assertEqual(set(self.submissions(earlier)), original - retried)
        self.assertIn("sample__right: failed (historical)", earlier)
        compact = self.cli("logs", "sample", "--history")
        compact_current, compact_earlier = compact.split("Historical submissions in current attempt " + attempt)
        self.assertNotIn("; submission ", compact_current)
        self.assertNotIn("Backend job:", compact)
        self.assertNotIn("Path:", compact)
        self.assertIn(failed, compact_earlier)
        self.assertIn("gwflow logs sample --history --details", compact)
        self.assertEqual(self.snapshot(), before)

        self.cli("run", "sample", "--force")
        self.settle()
        self.assertIn("Reuse", self.cli("run", "--dry-run"))
        latest = self.cli("logs", "sample", "--details")
        fresh = set(self.submissions(latest))
        self.assertNotIn(attempt, latest)
        self.assertTrue(fresh.isdisjoint(original | retried))
        self.cli("clean", "--attempt", attempt, "--delete")
        self.cli("clean", "sample", "--delete")
        before = self.snapshot()
        history = self.cli("logs", "sample", "--history", "--details")
        present, earlier = history.split("Historical attempt " + attempt)
        self.assertEqual(set(self.submissions(present)), fresh)
        self.assertCountEqual(self.submissions(earlier), original | retried)
        self.assertIn("sample__left: complete (historical)", earlier)
        self.assertIn("sample__gwflow_prepare: complete (historical)", earlier)
        self.assertIn("sample__gwflow_complete: complete (historical)", earlier)
        for line in history.splitlines():
            if line.strip().startswith("gwflow logs "):
                self.cli(*shlex.split(line.strip())[1:])
        self.assertIn("right-log", self.cli("logs", failed, "--no-pager"))
        self.assertIn("right-error", self.cli("logs", failed, "--stderr", "--no-pager"))
        self.assertEqual(self.snapshot(), before)
