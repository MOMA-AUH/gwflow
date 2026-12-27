"""Measure installed submission operations and separate uninstrumented times."""

import hashlib
from importlib.metadata import version
from inspect import getfile
import json
from pathlib import Path
import platform

from gwflow.attempts import records, store
from gwflow.execution import dispatch
from gwflow.storage import owned_files
from test_planning_directories import SubmissionDirectoryTests


def measure(tasks, depth):
    runs = {"tasks": tasks, "extra_depth": depth}
    for instrument in (True, False):
        case = SubmissionDirectoryTests()
        case.tasks, case.depth = tasks, depth
        try:
            case.setUp()
            for phase, data in case.measure(instrument=instrument).items():
                runs.setdefault(phase, {}).update(data)
        finally:
            case.doCleanups()
    return runs


if __name__ == "__main__":
    print(json.dumps({
        "python": platform.python_version(),
        "platform": platform.system(),
        "machine": platform.machine(),
        "gwf": version("gwf"),
        "gwflow": version("gwflow"),
        "sha256": {module.__name__: hashlib.sha256(Path(getfile(module)).read_bytes()).hexdigest()
                   for module in (records, store, dispatch, owned_files)},
        "runs": [measure(tasks, depth) for tasks in (1, 4) for depth in (0, 20)],
    }, indent=2))
