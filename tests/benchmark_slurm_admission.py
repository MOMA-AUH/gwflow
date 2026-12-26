"""Measure fresh consumer admission I/O separately from CLI submission times."""

import hashlib
from importlib.metadata import version
from inspect import getfile
import json
from pathlib import Path
import platform

from gwflow.attempts import store
from gwflow.inspection import observation_cache
from gwflow.storage import owned_files
from gwflow.submissions import admission, activity_checks
from test_slurm_admission import FreshProducerReadTests


def run(producers, computations, *, probe):
    case = FreshProducerReadTests()
    try:
        case.setUp()
        return case.submit_graph(producers, computations, probe=probe)
    finally:
        case.doCleanups()


def measure(producers, computations):
    result = run(producers, computations, probe=True)
    result["seconds"] = [run(producers, computations, probe=False)["seconds"] for _ in range(3)]
    return result


if __name__ == "__main__":
    print(json.dumps({
        "python": platform.python_version(),
        "platform": platform.system(),
        "machine": platform.machine(),
        "gwf": version("gwf"),
        "gwflow": version("gwflow"),
        "sha256": {module.__name__: hashlib.sha256(Path(getfile(module)).read_bytes()).hexdigest()
                   for module in (store, owned_files, admission, activity_checks, observation_cache)},
        "runs": [measure(p, c) for p in (1, 3) for c in (1, 4)],
    }, indent=2))
