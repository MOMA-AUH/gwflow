"""Compare installed log lookups as Task, attempt and retry counts grow."""

import hashlib
from importlib import import_module
from importlib.metadata import version
from inspect import getfile
import json
from pathlib import Path
import platform

from gwflow.attempts import store
from gwflow.planning import selection
from gwflow.submissions import log_lookup, observations
from test_planning_directories import LogInventoryTests


def measure(tasks, retries_per_attempt):
    case = LogInventoryTests()
    case.tasks = tasks
    try:
        case.setUp()
        for previous, retries in enumerate(retries_per_attempt):
            failed = []
            if retries:
                failed = case.retry_failed_computations(retries)
            else:
                case.run_complete("--force")
            commands = {
                "logs task0": ("task0",),
                "logs task0 --history": ("task0", "--history"),
                "logs --history": ("--history",),
                "logs task0__compute --no-pager": ("task0__compute", "--no-pager"),
            }
            if failed:
                commands["logs <FIRST_FAILED_SUBMISSION> --no-pager"] = (failed[0], "--no-pager")

            def run(instrument):
                results = {}
                for label, args in commands.items():
                    output, results[label] = case.measure_log(*args, instrument=instrument)
                    if "--no-pager" in args:
                        case.assertIn("failure 0" if args[0] in failed else "task log", output)
                        continue
                    selected = tasks if args == ("--history",) else 1
                    case.assertEqual(output.count("compute: complete;"), selected)
                    case.assertNotIn("live state unavailable", output)
                    historical = selected if "--history" in args else 0
                    case.assertEqual(output.count("Historical attempt "), historical * previous)
                    case.assertEqual(output.count("compute: failed (historical)"), historical * retries)
                return results

            counts = run(True)
            timed = [run(False) for _ in range(3)]
            yield {
                "tasks": tasks, "previous_per_task": previous, "retries_per_task": retries,
                "commands": {name: {**values, "seconds": [run[name]["seconds"] for run in timed]}
                             for name, values in counts.items()},
            }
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
                   for module in (store, import_module("gwflow.cli.logs"), selection, log_lookup, observations)},
        "runs": [*measure(1, (0,)), *measure(16, (0, 0, 0)), *measure(16, (1,)), *measure(16, (2,))],
    }, indent=2))
