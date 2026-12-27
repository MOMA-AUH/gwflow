"""Count installed cleanup record accesses separately from CLI timings."""

import hashlib
from importlib.metadata import version
from inspect import getfile
import json
from pathlib import Path
import platform

from gwflow.attempts import records, store
from gwflow.execution import cleanup_eligibility, work_cleanup
from test_planning_directories import CleanupOwnershipTests


def measure(tasks, transfers):
    def run(instrument):
        case = CleanupOwnershipTests()
        case.tasks = tasks
        try:
            case.setUp()
            return case.measure(transfers=transfers, instrument=instrument)
        finally:
            case.doCleanups()

    counts = run(True)
    timed = [run(False) for _ in range(3)]
    commands = {name: {**values, "seconds": [run[name]["seconds"] for run in timed]}
                for name, values in counts.items()}
    return {"tasks": tasks, "task0_transfers": transfers, "commands": commands}


if __name__ == "__main__":
    print(json.dumps({
        "python": platform.python_version(),
        "platform": platform.system(),
        "machine": platform.machine(),
        "gwf": version("gwf"),
        "gwflow": version("gwflow"),
        "sha256": {module.__name__: hashlib.sha256(Path(getfile(module)).read_bytes()).hexdigest()
                   for module in (records, store, cleanup_eligibility, work_cleanup)},
        "runs": [measure(16, 1), measure(1, 3)],
    }, indent=2))
