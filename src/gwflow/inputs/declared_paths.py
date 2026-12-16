"""Preserve declared path aliases without accessing their targets."""

import os
from pathlib import Path

from gwf.exceptions import WorkflowError


def declared_path(value, working_dir):
    if not isinstance(value, (str, os.PathLike)) or not os.fspath(value):
        raise WorkflowError("External inputs must be declared file paths")
    return str((Path(working_dir) / value).absolute())
