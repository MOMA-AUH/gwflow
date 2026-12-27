"""Measure installed clean and logs opens separately from command times."""

import hashlib
from importlib import import_module
from importlib.metadata import version
from inspect import getfile
import json
from pathlib import Path
import platform

from test_planning_directories import CommandDirectoryTests


def measure(depth):
    commands = {}
    for instrument in (True, False):
        case = CommandDirectoryTests()
        case.tasks, case.depth = 16, depth
        try:
            case.setUp()
            for command, data in case.measure(instrument=instrument).items():
                commands.setdefault(command, {}).update(data)
        finally:
            case.doCleanups()
    return {"tasks": case.tasks, "extra_depth": depth, "commands": commands}


if __name__ == "__main__":
    print(json.dumps({
        "python": platform.python_version(),
        "platform": platform.system(),
        "machine": platform.machine(),
        "gwf": version("gwf"),
        "gwflow": version("gwflow"),
        "sha256": {name: hashlib.sha256(Path(getfile(import_module(name))).read_bytes()).hexdigest()
                   for name in ("gwflow.cli.clean", "gwflow.cli.logs", "gwflow.cli.workflow_loading",
                                "gwflow.storage.owned_files")},
        "runs": [measure(depth) for depth in (0, 20)],
    }, indent=2))
