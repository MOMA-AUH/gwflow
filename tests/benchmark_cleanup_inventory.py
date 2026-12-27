"""Compare installed cleanup previews as unrelated Tasks and history grow."""

import hashlib
from importlib.metadata import version
from inspect import getfile
import json
from pathlib import Path
import platform

from gwflow.attempts import store
from gwflow.cli import clean
from gwflow.execution import cleanup_eligibility, output_eligibility
from gwflow.planning import execution_scope
from test_planning_directories import CleanupInventoryTests


def measure(tasks, generations):
    case = CleanupInventoryTests()
    case.tasks = tasks
    try:
        case.setUp()
        for previous in range(generations):
            case.run_complete("--force")
            counts = case.measure(previous=previous, instrument=True)
            timed = [case.measure(previous=previous, instrument=False) for _ in range(3)]
            commands = {name: {**values, "seconds": [run[name]["seconds"] for run in timed]}
                        for name, values in counts.items()}
            yield {"tasks": tasks, "previous_per_task": previous, "commands": commands}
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
                   for module in (store, clean, cleanup_eligibility, output_eligibility, execution_scope)},
        "runs": [*measure(1, 1), *measure(16, 3)],
    }, indent=2))
