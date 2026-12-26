"""Measure recorded Task lookups separately from uninstrumented CLI times."""

from collections import Counter
import hashlib
from importlib.metadata import version
from inspect import getfile
import json
from pathlib import Path
import platform
import time

from gwflow.attempts import records, store
from gwflow.storage import owned_files
from test_planning_io import ProducerEvidenceTests


def measure(command):
    case = ProducerEvidenceTests()
    try:
        case.setUp()
        case.configure_workflow(consumers=2, references=3)
        case.run_complete()
        _, report = case.probe(*command)
        counts = sum(map(Counter, report["recorded_lookups"]), Counter())
        case.finish()
        elapsed = []
        for _ in range(3):
            start = time.perf_counter()
            case.cli(*command)
            elapsed.append(time.perf_counter() - start)
            case.finish()
        return {"command": list(command), "lookups": len(report["recorded_lookups"]),
                "counts": dict(sorted(counts.items())), "seconds": elapsed}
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
                   for module in (records, store, owned_files)},
        "runs": [measure(command) for command in (("run", "--dry-run"), ("run",), ("run", "--force", "sample0"))],
    }, indent=2))
