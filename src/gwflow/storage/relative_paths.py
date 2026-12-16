"""Validate managed paths and reject overlapping destinations."""

import os
from pathlib import PurePosixPath

from gwf.exceptions import WorkflowError


def relative_path(value):
    try:
        value = os.fspath(value)
    except TypeError as exc:
        raise WorkflowError("Managed output paths must be relative filenames") from exc
    if (not isinstance(value, str) or not value or value.startswith("/")
            or ".." in value.split("/") or not PurePosixPath(value).parts
            or any(ord(char) < 32 for char in value) or any(char in value for char in "*?[]")):
        raise WorkflowError(f"Invalid managed relative path: {value!r}")
    return str(PurePosixPath(value))


def validate_destinations(paths):
    seen = set()
    for path in paths:
        if path in seen or any(path.startswith(other + "/") or other.startswith(path + "/")
                               for other in seen):
            raise WorkflowError(f"Managed output destination collision: {path}")
        seen.add(path)
