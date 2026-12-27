"""Measure installed cleanup commands with controlled Slurm and real workers."""

import hashlib
from importlib.metadata import version
from inspect import getfile
import json
from pathlib import Path
import platform
import time

from gwflow.cli import clean
from gwflow.execution import cleanup_eligibility, output_eligibility, remove_outputs
from gwflow.submissions import observations
from test_composite_cleanup import CompositeCleanupTests
from test_slurm_identity import SlurmCleanupTests, recorded_cleanup


def measure(unrelated, *, internal, instrument):
    case = CompositeCleanupTests() if internal else SlurmCleanupTests()
    try:
        if isinstance(case, SlurmCleanupTests):
            case.tasks = unrelated + 1
            case.setUp()
            env, _ = case.complete_workflow()
            commands = [(("task0",), "1 eligible"), ((), f"{case.tasks} eligible"),
                        (("--delete",), f"{case.tasks} removed")]
        else:
            case.setUp()
            env, _ = case.complete_slurm_pair(unrelated)
            commands = [(("Pair/Join", "--delete"), f"Output {case.diagnostics}: Removed"),
                        (("Pair/Join",), f"Output {case.diagnostics}: Already removed")]
        results = {}
        for args, expected in commands:
            command = " ".join(("clean", *args))
            if instrument:
                report, calls, batches = recorded_cleanup(case, env, *args)
                results[command] = {
                    "squeue": calls.count("squeue"),
                    "sacct": len(batches),
                    "requested_ids": sum(map(len, batches)),
                    "jobs_arguments": [",".join(batch) for batch in batches],
                }
            else:
                start = time.perf_counter()
                report = case.cli("-b", "slurm", "clean", *args, env=env)
                results[command] = time.perf_counter() - start
            case.assertIn(expected, report)
        return results
    finally:
        case.doCleanups()


def run(unrelated):
    commands = {}
    for internal in (False, True):
        counts = measure(unrelated, internal=internal, instrument=True)
        times = [measure(unrelated, internal=internal, instrument=False) for _ in range(3)]
        for name, result in counts.items():
            commands[name] = {**result, "seconds": [timed[name] for timed in times]}
    return {"unrelated_tasks": unrelated, "commands": commands}


if __name__ == "__main__":
    print(json.dumps({
        "python": platform.python_version(),
        "platform": platform.system(),
        "machine": platform.machine(),
        "gwf": version("gwf"),
        "gwflow": version("gwflow"),
        "sha256": {module.__name__: hashlib.sha256(Path(getfile(module)).read_bytes()).hexdigest()
                   for module in (clean, cleanup_eligibility, output_eligibility, remove_outputs, observations)},
        "runs": [run(0), run(3)],
    }, indent=2))
