"""Define and validate image input layouts."""

import json
from pathlib import Path

from gwf.exceptions import WorkflowError

from gwflow.storage.relative_paths import relative_path, validate_destinations


def reference_key(reference):
    return json.dumps(reference, sort_keys=True)


def input_layout(references, outputs, retained_path, overrides):
    def default_name(value):
        if isinstance(value, str):
            return Path(value).name
        if "logical_input" in value:
            return value["logical_input"] + ".json"
        path = value["file"] if "target" in value else retained_path(value)
        return Path(path).name

    assigned = {}
    for name, reference in overrides.items():
        if reference not in references:
            raise WorkflowError("stage_as must reference an already-declared target input")
        key = reference_key(reference)
        if key in assigned:
            raise WorkflowError("stage_as assigns multiple paths to one logical input")
        assigned[key] = relative_path(name)
    names = [assigned.get(reference_key(value)) or relative_path(default_name(value))
             for value in references]
    try:
        validate_destinations([*names, *outputs])
    except WorkflowError as error:
        raise WorkflowError(f"{error}. Use stage_as to choose distinct input paths.") from error
    return dict(zip(names, references))


def valid_layout(layout, references, outputs):
    if (not isinstance(layout, dict) or any(relative_path(name) != name for name in layout)
            or sorted(map(reference_key, layout.values())) != sorted(map(reference_key, references))):
        return False
    validate_destinations([*layout, *outputs])
    return True
