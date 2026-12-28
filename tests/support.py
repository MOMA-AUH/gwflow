"""Completion and reuse through the installed API and managed CLI."""

from collections import Counter
import errno
import fcntl
import json
import os
import pty
from pathlib import Path
import shutil
import select
import socket
import subprocess
import struct
import sys
import tempfile
import termios
import time
import unittest

from gwf.backends.local import Client, LocalStatus, get_socket_path


GWF = str(Path(sys.executable).with_name("gwf"))
GWFLOW = str(Path(sys.executable).with_name("gwflow"))
FIXTURES = Path(__file__).parent / "fixtures"

# Storage and lifecycle fixtures fill in targets after creating a decorated
# definition so individual tests can vary declarations before registration.
TASK_FACTORY = """from gwflow import Task, task_template
@task_template
def empty_task(inputs, **options):
    return Task(inputs, **options)
"""


class LocalBackendTestCase(unittest.TestCase):
    executable = GWFLOW
    workers = 2
    worker_memory: str | None = None
    worker_debug = False

    def setUp(self):
        self.work = self.make_workdir()
        (self.work / "input.txt").write_text("hello\n")
        (self.work / "extra.txt").write_text("extra\n")
        self.configure_workflow()
        self.config = {"backend": "local"}
        self.configure()
        self.worker = self.start_worker()

    def make_workdir(self, prefix="gwflow reuse "):
        temporary = tempfile.TemporaryDirectory(prefix=prefix)
        self.addCleanup(temporary.cleanup)
        return Path(temporary.name)

    def start_worker(self, *, env=None, start_new_session=False, working_dir=None):
        command = [self.executable]
        if self.worker_debug:
            command += ["--verbose", "debug"]
        command += ["workers", "-n", str(self.workers)]
        if self.worker_memory is not None:
            command += ["--max-memory", self.worker_memory]
        worker = subprocess.Popen(
            command,
            cwd=self.work if working_dir is None else working_dir,
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, env=env,
            start_new_session=start_new_session,
        )
        self.addCleanup(self.stop_worker, worker)
        directory = self.work if working_dir is None else working_dir
        self.wait_for(lambda: self.worker_ready(worker, directory))
        return worker

    def use_apptainer_fixture(self):
        self.stop_worker(self.worker)
        executable = self.work / "apptainer"
        executable.write_text(f"#!{sys.executable}\n" + (FIXTURES / "apptainer_fixture.py").read_text())
        executable.chmod(0o755)
        (self.work / "options.json").write_text("{}")
        self.worker = self.start_worker(env={**os.environ, "GWFLOW_TEST_IMAGE_FIXTURE": str(self.work),
                                             "PATH": str(self.work) + os.pathsep + os.environ["PATH"]})

    def worker_ready(self, worker, working_dir):
        if worker.poll() is not None:
            self.fail(f"workers exited: {worker.stderr.read()}")
        try:
            with Client.connect(get_socket_path(working_dir)) as client:
                client.status()
                return True
        except OSError:
            return False

    def stop_worker(self, worker):
        worker.terminate()
        try:
            worker.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            worker.kill()
            worker.communicate(timeout=10)

    def wait_for(self, predicate):
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.05)
        self.fail("Timed out waiting for local jobs")

    def configure(self, **options):
        self.config.update(options)
        (self.work / ".gwfconf.json").write_text(json.dumps(self.config))

    def state_backend(self, states):
        shutil.copy(FIXTURES / "state_backend.py", self.work)
        metadata = self.work / "state_backend-1.0.dist-info"
        metadata.mkdir(exist_ok=True)
        (metadata / "entry_points.txt").write_text("[gwf.backends]\nstate_fixture = state_backend:setup\n")
        (self.work / "backend-state.json").write_text(json.dumps(states))
        return {**os.environ, "PYTHONPATH": str(self.work)}

    def configure_workflow(self, **options):
        raise NotImplementedError("Tests supply the public workflow declaration")

    def cli_result(self, *args, success=True, env=None):
        result = subprocess.run(
            [self.executable, *args], cwd=self.work, capture_output=True, text=True,
            timeout=30, env=env,
        )
        output = result.stdout + result.stderr
        if success:
            self.assertEqual(result.returncode, 0, output)
        else:
            self.assertNotEqual(result.returncode, 0, output)
        return result

    def cli(self, *args, success=True, env=None):
        result = self.cli_result(*args, success=success, env=env)
        return result.stdout + result.stderr

    def task_attempts(self, *, success=True, env=None):
        output = self.cli("run", "--dry-run", "--details", success=success, env=env)
        attempts = {}
        for section in output.split("Details for Task ")[1:]:
            name, details = section.split(":\n", 1)
            attempts[name] = next(line.removeprefix("  Attempt: ")
                                  for line in details.splitlines() if line.startswith("  Attempt: "))
        return attempts

    def terminal_cli(self, *args, width=100, env=None, success=True, no_color=None, merge_stderr=False):
        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, width, 0, 0))
        environment = {**os.environ, "TERM": "xterm-256color", "COLUMNS": str(width),
                       "PYTHONIOENCODING": "utf-8", "NO_COLOR": "", **(env or {})}
        if no_color is not None:
            environment["NO_COLOR"] = "1" if no_color else ""
        output = bytearray()
        with tempfile.TemporaryFile() as errors:
            process = subprocess.Popen([self.executable, *args], cwd=self.work, stdout=slave,
                                       stderr=slave if merge_stderr else errors, env=environment)
            os.close(slave)
            deadline = time.monotonic() + 30
            try:
                while True:
                    if time.monotonic() >= deadline:
                        self.fail("Timed out reading terminal command")
                    if not select.select([master], [], [], 0.1)[0]:
                        continue
                    try:
                        chunk = os.read(master, 65536)
                    except OSError as error:
                        if error.errno != errno.EIO:
                            raise
                        break
                    if not chunk:
                        break
                    output.extend(chunk)
                process.wait(timeout=10)
            finally:
                os.close(master)
                if process.poll() is None:
                    process.kill()
                    process.wait()
            errors.seek(0)
            encoding = environment["PYTHONIOENCODING"].split(":")[0]
            result = subprocess.CompletedProcess(process.args, process.returncode,
                                                 output.decode(encoding).replace("\r\n", "\n"), errors.read().decode(encoding))
        if success:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        else:
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        return result

    def finish(self):
        def done():
            with Client.connect(get_socket_path(self.work)) as client:
                states = client.status()
            self.assertFalse(any(state == LocalStatus.FAILED for state in states.values()), states)
            return states and all(state == LocalStatus.COMPLETED for state in states.values())
        self.wait_for(done)

    def settle(self):
        def inactive():
            with Client.connect(get_socket_path(self.work)) as client:
                states = client.status()
            return states and not any(state in (LocalStatus.SUBMITTED, LocalStatus.RUNNING)
                                      for state in states.values())
        self.wait_for(inactive)

    def assertNoSubmissions(self, output):
        # Cover both the installed bootstrap's gwf log and managed receipts.
        self.assertNotRegex(output, r"Submitted target|Submitted [1-9]\d* jobs? across|[1-9]\d* jobs? confirmed submitted")

    def assertNextAction(self, task, action, reason_code):
        row, = json.loads(self.cli_result("status", task, "--json").stdout)["tasks"]
        self.assertEqual((row["next_action"], row["reason"]["code"]), (action, reason_code))

    def run_complete(self, *options):
        output = self.cli("run", *options)
        self.finish()
        return output

    def trace(self):
        return Counter((self.work / "trace.txt").read_text().splitlines())
