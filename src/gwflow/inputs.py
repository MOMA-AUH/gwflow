"""External paths keep their declared aliases and compare resolved metadata."""

import os
from pathlib import Path
import stat

from gwf.exceptions import WorkflowError

from . import _observations
from .inspection_errors import InspectionBlocker


def declared_path(value, working_dir):
    if not isinstance(value, (str, os.PathLike)) or not os.fspath(value):
        raise WorkflowError("External inputs must be declared file paths")
    return str((Path(working_dir) / value).absolute())


def representation_paths(structure):
    return [path for value in structure.get("logical_inputs", {}).values()
            for path in value["representation"]["files"].values()]


def check_representation_files(structure, locations, *, refresh=False):
    observe(representation_paths(structure), locations, refresh=refresh)


def external_paths(structure, *, include_logical=True):
    """List ordinary external paths, optionally including representation files."""
    paths = [value for value in structure["inputs"] if isinstance(value, str)]
    if include_logical:
        paths.extend(representation_paths(structure))
    return paths


def check_fresh_inputs(structure, locations, *, refresh=False):
    observe(external_paths(structure), locations, refresh=refresh)


def validate_location(path, resolved, locations):
    for candidate in (path, resolved):
        if any(candidate == root or root in candidate.parents for root in locations.values()):
            raise WorkflowError(f"External input points into managed storage: {path}")


def observe(paths, locations, *, refresh=False):
    result = {}
    for alias in paths:
        try:
            def read():
                path = Path(alias)
                resolved = path.resolve(strict=True)
                validate_location(path, resolved, locations)
                info = resolved.stat()
                if not stat.S_ISREG(info.st_mode):
                    raise InspectionBlocker("input_unavailable", f"External input must resolve to a regular file: {alias}")
                return {"resolved": str(resolved), "size": info.st_size, "mtime_ns": info.st_mtime_ns}
            # Failed observations are never retained, so acquisition/publication
            # after an absence can be observed immediately in this pass.
            result[alias] = _observations.reuse("external-input", (alias, tuple(sorted(locations.items()))),
                                              read, refresh=refresh)
        except (OSError, RuntimeError) as error:
            raise InspectionBlocker("input_unavailable", f"Cannot observe external input {alias}: {error}") from error
    return result


def valid(observations, paths):
    return (isinstance(observations, dict) and observations.keys() == set(paths)
            and all(isinstance(value, dict) and isinstance(value.get("resolved"), str)
                    and Path(value["resolved"]).is_absolute()
                    and type(value.get("size")) is int and value["size"] >= 0
                    and type(value.get("mtime_ns")) is int for value in observations.values()))
