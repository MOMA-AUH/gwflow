"""Measure fresh frontend runs separately with and without I/O instrumentation."""

import hashlib
from importlib.metadata import version
from inspect import getfile
import json
from pathlib import Path
import platform

from gwflow.attempts import store
from gwflow.execution import dispatch
from test_result_ownership import OwnershipCommandScalingTests


def measure(count):
    result = {"tasks": count}
    for instrument in (True, False):
        case = OwnershipCommandScalingTests()
        try:
            case.setUp()
            result.update(case.measure_fresh_run(count, instrument=instrument))
        finally:
            case.doCleanups()
    return result


if __name__ == "__main__":
    print(json.dumps({
        "python": platform.python_version(),
        "platform": platform.system(),
        "machine": platform.machine(),
        "gwf": version("gwf"),
        "gwflow": version("gwflow"),
        "sha256": {module.__name__: hashlib.sha256(Path(getfile(module)).read_bytes()).hexdigest()
                   for module in (store, dispatch)},
        "runs": [measure(count) for count in (4, 8, 16)],
    }, indent=2))
