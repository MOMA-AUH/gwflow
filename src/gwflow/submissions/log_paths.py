"""Resolve log locations using the admitting scheduler directory."""

import os.path

from gwf.exceptions import WorkflowError
from gwf.log_storage import get_log_paths


def check_log_alias(path, public_name):
    """Only public-name symlinks may be replaced in the shared log directory."""
    if os.path.lexists(path) and not path.is_symlink():
        raise WorkflowError(f"Public job name {public_name!r} collides with an existing log: {path}")


def submission_log_directory(intent, scheduler_dir):
    # Local Submissions recorded their directory before stores recorded submission authority.
    backend = intent["backend"]
    directory = backend.get("working_dir") if backend.get("name") == "local" else None
    return directory if isinstance(directory, str) and os.path.isabs(directory) else scheduler_dir


def submission_log_paths(scheduler_dir, intent):
    directory = submission_log_directory(intent, scheduler_dir)
    return job_log_paths(directory, intent["submission"])


def job_log_paths(scheduler_dir, submission):
    return {stream: str(path) for stream, path in zip(("stdout", "stderr"), get_log_paths(scheduler_dir, submission))}
