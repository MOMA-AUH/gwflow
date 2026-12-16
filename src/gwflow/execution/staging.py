"""Stage declared inputs for a scheduled job."""

import os
from pathlib import Path

from gwflow.inputs import logical
from gwflow.inputs.staging_layout import reference_key
from gwflow.storage import owned_files


def _link(source, destination):
    with owned_files.directory(destination.parent, create=True) as parent:
        os.symlink(source, destination.name, dir_fd=parent)
        owned_files.sync_directory(parent)


def prepare_descriptors(target, selections, baseline, directory):
    paths, sources = {}, set()
    for reference in target["inputs"]:
        if not isinstance(reference, dict) or "logical_input" not in reference:
            continue
        name = reference["logical_input"]
        path = directory / f"{len(paths)}.json"
        document = logical.descriptor(name, selections[name], baseline)
        if target["image"] is not None:
            # File keys are arbitrary JSON strings. Keep them in the descriptor
            # and allocate private filenames independently of keys and basenames.
            for index, key in enumerate(sorted(document["files"])):
                source = Path(document["files"][key])
                destination = path.with_suffix("") / str(index)
                _link(source, destination)
                document["files"][key] = str(destination)
                sources.add(source.parent)
        owned_files.publish(path, document, replace=False)
        paths[name] = path
    return paths, sources


def stage(layout, work, resolve_source):
    paths, sources = {}, set()
    for name, reference in layout.items():
        source = Path(resolve_source(reference))
        destination = work / name
        _link(source, destination)
        paths[reference_key(reference)] = destination
        sources.add(source.parent)
    return paths, sources
