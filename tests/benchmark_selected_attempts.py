"""Compare installed Cancellation and recovery as unrelated Task counts grow."""

import hashlib
from importlib import import_module
from importlib.metadata import version
from inspect import getfile
import json
import os
from pathlib import Path
import platform
from unittest.mock import patch

from gwflow.attempts import store
from gwflow.planning import selection
from test_planning_directories import SelectedAttemptTests
from test_planning_io import path_operations


def measure_command(case, args, expected, *, prepare=None):
    def run(instrument):
        if prepare:
            prepare()
        if instrument:
            output, report = case.probe(*args)
        else:
            output, report = case.measure_command(*args, instrument=False)
        case.assertIn(expected, output)
        return report

    report = run(True)
    return {
        "task_name_listings": path_operations(report, "listdir", "/tasks"),
        "selection_reads": path_operations(report, "read", "/current.json"),
        "state_reads": path_operations(report, "read", "/record-state.json"),
        "individual_attempt_reads": path_operations(report, "read", "/attempt.json"),
        "all_attempt_file_reads": sum(n for phase in report["paths"].values() for path, n in phase.items()
                                      if path.startswith("read:") and "/tasks/" in path and "/attempts/" in path),
        "lock_opens": path_operations(report, "file_opens", "/records.lock"),
        "seconds": [run(False)["seconds"] for _ in range(3)],
    }


def measure(tasks):
    case = SelectedAttemptTests()
    case.tasks = tasks
    try:
        case.setUp()
        case.run_complete()
        commands = {
            "cancel task0 --dry-run": measure_command(case, ("cancel", "task0", "--dry-run"),
                                                     "All 3 jobs confirmed inactive"),
            "recover task0 (completed)": measure_command(case, ("recover", "task0"), "No unresolved submissions"),
        }
        env = case.inject(running_prefix="task0", record_cancellations=True, accept_cancel_only=True)
        with patch.dict(os.environ, env):
            commands["-b recovery_fixture cancel task0"] = measure_command(
                case, ("-b", "recovery_fixture", "cancel", "task0"), "3 cancellation requests accepted")
        # Give each invocation its own unresolved Submission, outside the timed interval.
        commands["recover task0 (unresolved)"] = measure_command(
            case, ("recover", "task0"), "Resolved submission task0__gwflow_complete__", prepare=case.interrupt_completion)
        return {"tasks": tasks, "commands": commands}
    finally:
        case.doCleanups()


if __name__ == "__main__":
    print(json.dumps({
        "python": platform.python_version(),
        "platform": platform.system(),
        "machine": platform.machine(),
        "gwf": version("gwf"),
        "gwflow": version("gwflow"),
        "sha256": {module.__name__: hashlib.sha256(Path(getfile(module)).read_bytes()).hexdigest()
                   for module in (store, selection, import_module("gwflow.cli.cancel"), import_module("gwflow.cli.recover"))},
        "runs": [measure(tasks) for tasks in (1, 4, 16)],
    }, indent=2))
