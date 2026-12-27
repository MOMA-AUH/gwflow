"""Measure installed file cleanup with independent file and Task counts."""

import hashlib
from importlib.metadata import version
from inspect import getfile
import json
from pathlib import Path
import platform

from gwflow import cleanup_snapshot
from gwflow.cli import clean, workflow_loading
from gwflow.execution import cleanup_eligibility, output_eligibility, remove_outputs
from gwflow.storage import submission_lock
from test_composite_cleanup import CompositeCleanupTests


def measure(unrelated, files, *, instrument):
    case = CompositeCleanupTests()
    try:
        case.setUp()
        previous = case.prepare_output_cleanup(unrelated, files)
        return case.measure_output_cleanup(previous, files, instrument=instrument)
    finally:
        case.doCleanups()


def run(unrelated, files):
    counts = measure(unrelated, files, instrument=True)
    seconds = [measure(unrelated, files, instrument=False)["seconds"] for _ in range(3)]
    return {"unrelated_tasks": unrelated, "internal_files": files, **counts, "seconds": seconds}


if __name__ == "__main__":
    print(json.dumps({
        "python": platform.python_version(),
        "platform": platform.system(),
        "machine": platform.machine(),
        "gwf": version("gwf"),
        "gwflow": version("gwflow"),
        "sha256": {module.__name__: hashlib.sha256(Path(getfile(module)).read_bytes()).hexdigest()
                   for module in (clean, workflow_loading, submission_lock, cleanup_eligibility,
                                  output_eligibility, remove_outputs, cleanup_snapshot)},
        "runs": [run(unrelated, files) for unrelated in (0, 5) for files in (1, 3)],
    }, indent=2))
