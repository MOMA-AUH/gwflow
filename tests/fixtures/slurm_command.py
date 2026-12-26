"""Controlled Slurm command-line contract, executing jobs on real local workers."""

import time

# Include fixture imports in command measurements. The enclosing run also
# includes interpreter startup, process teardown and the frontend's work.
started = time.perf_counter()

import argparse
import atexit
import io
import fcntl
import json
import os
import re
import shlex
from pathlib import Path
import sys

from gwf.backends.local import Client, LocalStatus, get_socket_path
from gwf.executors import deserialize


work = Path(os.environ["GWF_SLURM_FIXTURE_ROOT"])
command = Path(sys.argv[0]).name
socket_path = get_socket_path(work)
# Serialize admission and its mapping publication. Only this fixture knows the
# native session-bearing IDs; the production adapter sees Slurm decimal IDs.
lock = (work / "slurm-fixture.lock").open("a")
fcntl.flock(lock, fcntl.LOCK_EX)
mapping_path = work / "slurm-local-jobs.json"
mapping = json.loads(mapping_path.read_text()) if mapping_path.exists() else {}
submitted_path = work / "slurm-submitted.jsonl"
submissions = {item["id"]: item for item in
               (map(json.loads, submitted_path.read_text().splitlines()) if submitted_path.exists() else [])}
names = {job_id: item["name"] for job_id, item in submissions.items()}
override_path = work / "slurm-observations.json"
overrides = json.loads(override_path.read_text()) if override_path.exists() else {}


def local_id(slurm_id, *, allow_expired=False):
    if not re.fullmatch(r"[1-9][0-9]*", slurm_id) or (slurm_id not in mapping and not allow_expired):
        raise SystemExit(f"Invalid controlled Slurm job identifier: {slurm_id}")
    return mapping.get(slurm_id)


if command == "sbatch":
    job_id = str(10001 + len(mapping))
    script = sys.stdin.read()
    directives = []
    for line in script.partition("\n\n")[0].splitlines():
        if not line.startswith("#SBATCH "):
            continue
        arguments = shlex.split(line.removeprefix("#SBATCH "), comments=True)
        directives.extend(arguments)
        if line.startswith(("#SBATCH --output=", "#SBATCH --error=")):
            # sbatch groups quoted whitespace and rejects leftover arguments.
            if len(arguments) != 1:
                raise SystemExit(f"Invalid Slurm log directive: {arguments!r}")
    # sbatch applies directives, then environment settings, then command options.
    options = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    options.add_argument("-J", "--job-name", default="sbatch")
    options.add_argument("-p", "--partition")
    options.add_argument("-o", "--output", default="slurm-%j.out")
    options.add_argument("-e", "--error")
    site_options = [f"{option}={os.environ[key]}" for option, key in
                    (("--job-name", "SBATCH_JOB_NAME"), ("--partition", "SBATCH_PARTITION"),
                     ("--output", "SBATCH_OUTPUT"), ("--error", "SBATCH_ERROR"))
                    if key in os.environ]
    effective, _ = options.parse_known_args([*directives, *site_options, *sys.argv[1:]])
    # Expand the winning filename patterns. Slurm defaults stderr to stdout.
    replacements = {"%%": "%", "%j": job_id}
    log_paths = {option: re.sub(r"%[%j]", lambda match: replacements[match[0]], path)
                 for option, path in (("--output", effective.output), ("--error", effective.error or effective.output))}
    target = deserialize(io.StringIO(script))
    submission_name = target.name
    fault_job = os.environ.get("GWFLOW_TEST_SLURM_JOB_FAULT")
    if fault_job and submission_name.startswith(fault_job + "__"):
        original = shlex.split(target.spec.removeprefix("exec "))
        target.spec = "exec " + shlex.join([
            sys.executable, str(work / "job_fault.py"), str(work), *original[1:]])
    if os.environ.get("GWFLOW_TEST_SLURM_TRACE_LOGS"):
        # A scheduler prologue makes even quiet lifecycle jobs distinguishable.
        name = shlex.quote(submission_name)
        stdout, stderr = log_paths["--output"], log_paths["--error"]
        redirect_error = "2>&1" if stderr == stdout else "2>" + shlex.quote(stderr)
        target.spec = f"exec >{shlex.quote(stdout)} {redirect_error}\necho {name} stdout\necho {name} stderr >&2\n" + target.spec
        # Keep the local worker's own capture files separate from the Slurm destinations.
        target.name = f"slurm-fixture-{job_id}"
    dependencies = []
    for argument in sys.argv[1:]:
        if argument.startswith("--dependency=afterok:"):
            dependencies = [local_id(item) for item in argument.split(":")[1:]]
    with Client.connect(socket_path) as client:
        execution_id = client.submit(target, deps=dependencies)
    mapping[job_id] = execution_id
    mapping_path.write_text(json.dumps(mapping))
    with (work / "slurm-submitted.jsonl").open("a") as stream:
        stream.write(json.dumps({"id": str(job_id), "name": effective.job_name, "partition": effective.partition,
                                 "args": sys.argv[1:], "script": script, "log_paths": log_paths,
                                 "seconds": time.perf_counter() - started}) + "\n")
    lost_ack = os.environ.get("GWFLOW_TEST_SLURM_LOSE_ACK")
    if lost_ack and submission_name.startswith(lost_ack + "__"):
        raise SystemExit("Controlled lost Slurm acknowledgement")
    print(overrides.get("sbatch", {}).get(job_id, {}).get("reported_id", job_id))
elif command in ("squeue", "sacct"):
    if command == "squeue" and any("%E" in arg for arg in sys.argv) and (work / "hold-installation-query").exists():
        (work / "installation-query-held").touch()
        deadline = time.monotonic() + 30
        while not (work / "release-installation-query").exists():
            if time.monotonic() > deadline:
                raise SystemExit("Timed out waiting for installation query fixture")
            time.sleep(0.025)
    next_snapshot = work / f"slurm-observations-after-{command}.json"
    if next_snapshot.exists():
        # This call uses the overrides already read under the fixture lock.
        next_snapshot.replace(override_path)
    delayed_snapshot = work / f"slurm-observations-after-second-{command}.json"
    if delayed_snapshot.exists():
        delayed_snapshot.replace(next_snapshot)
    selected = mapping
    if command == "sacct" and "--jobs" in sys.argv:
        requested = sys.argv[sys.argv.index("--jobs") + 1].split(",")
        selected = {}
        for job_id in requested:
            execution_id = local_id(job_id, allow_expired=True)
            if execution_id is not None:
                selected[job_id] = execution_id
        if os.environ.get("GWFLOW_TEST_SACCT_ERROR_JOB") in requested:
            raise SystemExit("Controlled scheduler accounting batch failure")
    if os.environ.get("GWFLOW_TEST_RECORD_SLURM_QUERIES"):
        @atexit.register
        def record_query():
            query = {"command": command, "args": sys.argv[1:], "submitted": len(submissions),
                     "seconds": time.perf_counter() - started}
            with (work / "slurm-queries.jsonl").open("a") as stream:
                stream.write(json.dumps(query) + "\n")
    if (work / "slurm-query-error").exists() or (work / f"{command}-error").exists():
        raise SystemExit("Controlled scheduler query failure")
    if not (work / "forgotten-slurm-history").exists():
        with Client.connect(socket_path) as client:
            states = client.status()
        short = {LocalStatus.SUBMITTED: "PD", LocalStatus.RUNNING: "R"}
        for job_id, execution_id in selected.items():
            state = states.get(execution_id, LocalStatus.UNKNOWN)
            name = names[job_id]
            override = overrides.get(command, {}).get(job_id, {})
            name = override.get("name", name)
            state_name = override.get("state", 'PENDING' if state == LocalStatus.SUBMITTED else 'TIMEOUT' if state == LocalStatus.KILLED else state.name)
            if override.get("missing"):
                continue
            if command == "squeue":
                states_filter = os.environ.get("SQUEUE_STATES")
                partitions_filter = os.environ.get("SQUEUE_PARTITION")
                if states_filter and state_name not in states_filter.upper().split(","):
                    continue
                if partitions_filter and "default" not in partitions_filter.split(","):
                    continue
            fields = any("jobname" in arg.lower() or "%j" in arg for arg in sys.argv)
            if fields:
                active_states = {"PENDING": "PD", "RUNNING": "R", "COMPLETING": "CG",
                                 "CONFIGURING": "CF", "STOPPED": "ST"}
                if command == "sacct" or state_name in active_states:
                    reported = active_states.get(state_name, state_name) if any("%t" in arg for arg in sys.argv) else state_name
                    reported = override.get("reported_state", reported)
                    reported_id = override.get("reported_id", job_id)
                    columns = [reported_id, reported, name]
                    if any("%E" in arg for arg in sys.argv):
                        selected_dependency = next((arg.split("=", 1)[1] for arg in reversed(submissions[job_id]["args"])
                                                    if arg.startswith("--dependency=")), "(null)")
                        columns.append(override.get("dependency", selected_dependency))
                    print("|".join(columns))
                    for extra in override.get("extra_rows", []):
                        print(extra)
                continue
            if command == "squeue" and state_name in ("PENDING", "RUNNING"):
                print(f"{job_id};{'PD' if state_name == 'PENDING' else 'R'}")
            elif command == "sacct":
                print(f"{job_id}|{state_name}")
elif command == "scancel":
    if "--version" in sys.argv:
        print(os.environ.get("GWFLOW_TEST_SCANCEL_VERSION", "slurm 25.11.6"))
        raise SystemExit(0)
    local_id(sys.argv[-1])
    job_id = sys.argv[-1]
    name = overrides.get("scancel", {}).get(job_id, {}).get("name", names[job_id])
    expected = next((arg.removeprefix("--name=") for arg in sys.argv if arg.startswith("--name=")), None)
    if "--ctld" in sys.argv and expected != name:
        raise SystemExit("scancel: error: No active jobs match ALL job filters")
    # A cancellation request is deliberately not a confirmed cancellation.
    with (work / "slurm-cancelled.jsonl").open("a") as stream:
        stream.write(json.dumps({"id": job_id, "name": name, "args": sys.argv[1:]}) + "\n")
    (work / "cancellation-requested").touch()
else:
    raise SystemExit(f"unexpected fixture command: {command}")
