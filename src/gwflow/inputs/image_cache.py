"""Acquire and check local images for the selected Tasks."""

import fcntl
import os
import subprocess
import tempfile
from pathlib import Path

from gwf.exceptions import WorkflowError

from gwflow.display.activity import activity, message
from gwflow.inputs import external_files
from gwflow.inputs.image_references import REGISTRY_PREFIXES
from gwflow.inspection import observation_cache


def _readable(path, locations, *, refresh=False):
    observed = external_files.observe([str(path)], locations, refresh=refresh)
    if not os.access(observed[str(path)]["resolved"], os.R_OK):
        raise WorkflowError("image is not readable")


def _acquire(reference, path, locations):
    if os.path.lexists(path):
        _readable(path, locations)
        return
    external_files.validate_location(path, path.resolve(), locations)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Keep the coordination file: unlinking it could let different callers
    # lock different inodes for the same entry. Closing the descriptor releases
    # ownership, including when the frontend is killed; workers do not inherit it.
    with path.with_suffix(".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            with activity(f"Waiting for image acquisition: {reference}"):
                fcntl.flock(lock, fcntl.LOCK_EX)
        if not os.path.lexists(path):
            try:
                _pull(reference, path, locations)
            except (WorkflowError, OSError, RuntimeError) as error:
                message(f"Failed to pull image: {reference}: {error}", err=True)
                raise
        # This process or the lock's previous owner may have installed a new
        # image after an earlier successful observation of this same alias.
        _readable(path, locations, refresh=True)


def _pull(reference, path, locations):
    with tempfile.TemporaryDirectory(prefix=".pull-", dir=path.parent) as temporary:
        acquired = Path(temporary) / "image.sif"
        with activity(f"Pulling image: {reference}"):
            result = subprocess.run(["apptainer", "pull", "--disable-cache", str(acquired), reference],
                                    capture_output=True, text=True)
        if result.returncode:
            raise WorkflowError(f"Apptainer pull failed (exit {result.returncode}): {result.stderr.strip()}")
        _readable(acquired, locations)
        try:
            os.link(acquired, path)
        except FileExistsError:
            # Never overwrite an entry created outside acquisition coordination.
            pass
    message(f"Pulled image: {reference}", err=True)


def resolve(task, structure, locations):
    for local, target in structure["targets"].items():
        if target["image"] is None:
            continue
        reference = task.targets[local].image
        try:
            def inspect():
                if reference.startswith(REGISTRY_PREFIXES):
                    _acquire(reference, Path(target["image"]), locations)
                else:
                    _readable(target["image"], locations)
            observation_cache.reuse("image", (reference, target["image"], tuple(sorted(locations.items()))), inspect)
        except (WorkflowError, OSError, RuntimeError) as error:
            raise WorkflowError(f"Target {local}: image unavailable for {reference!r} at {target['image']}: {error}") from error
