"""Validate stored attempts and their canonical definitions."""

import hashlib
import json
from pathlib import Path

from gwf.exceptions import WorkflowError
from gwf.utils import is_valid_name

from gwflow.attempts.identifiers import valid_identifier
from gwflow.authoring.dependency_graph import is_composite, ordered_targets, producer_names
from gwflow.authoring.names import public_job_name, valid_task_name
from gwflow.authoring.shell_templates import shell
from gwflow.inputs import staging_layout
from gwflow.inputs.logical import valid_selections
from gwflow.storage.relative_paths import relative_path, validate_destinations


def execution_job_name(task, local, generation):
    return f"{public_job_name(task, local)}__{generation}"


def valid_metadata(observations, paths):
    return (isinstance(observations, dict) and observations.keys() == set(paths)
            and all(isinstance(value, dict) and type(value.get("size")) is int
                    and value["size"] >= 0 and type(value.get("mtime_ns")) is int
                    for value in observations.values()))


def definition_fingerprint(structure, commands, tracking):
    definition = {"structure": structure, "commands": commands if tracking else None}
    return hashlib.sha256(json.dumps(definition, sort_keys=True).encode()).hexdigest()


def valid_command(command, target, local):
    try:
        if "literal" in command:
            return set(command) == {"literal"} and isinstance(command["literal"], str)
        if set(command) != {"template", "bindings"}:
            return False
        shell(command["template"], **command["bindings"])
        for binding in command["bindings"].values():
            if set(binding) == {"external"} and binding["external"] in target["inputs"]:
                continue
            if set(binding) in ({"task", "output"}, {"logical_input"}) and binding in target["inputs"]:
                continue
            if (set(binding) != {"target", "file"} or not
                    ((binding["target"] == local and binding["file"] in target["outputs"]) or binding in target["inputs"])):
                return False
        return True
    except (KeyError, TypeError, ValueError, AttributeError, WorkflowError):
        return False


def _valid_input(path):
    if isinstance(path, str):
        return Path(path).is_absolute()
    return (isinstance(path, dict) and set(path) == {"task", "output"}
            and valid_task_name(path["task"])
            and isinstance(path["output"], str) and bool(path["output"]))


def _valid_producers(attempt, structure):
    producers = attempt["producers"]
    exposed = structure.get("exposed_producers", [])
    return (valid_selections(structure.get("logical_inputs", {}))
            and isinstance(exposed, list) and exposed == sorted(set(exposed)) and all(map(valid_task_name, exposed))
            and isinstance(structure["inputs"], list) and all(map(_valid_input, structure["inputs"]))
            and isinstance(producers, dict) and set(producers) == set(producer_names(structure))
            and attempt["task"] not in producers and all(map(valid_identifier, producers.values())))


def _valid_generations(attempt, targets):
    if "repair_from" in attempt:
        if not valid_identifier(attempt["repair_from"]) or attempt["repair_from"] == attempt["operation"]:
            return False
    return (set(targets) == set(attempt["executions"]) == set(attempt["commands"])
            and set(attempt["jobs"]) == set(targets) | {"gwflow_prepare", "gwflow_complete"}
            and valid_identifier(attempt["preparation"]) and valid_identifier(attempt["operation"])
            and type(attempt["command_tracking"]) is bool and type(attempt["managed_tmpdir"]) is bool)


def _valid_reference(reference, structure):
    if reference in structure["inputs"]:
        return True
    if not isinstance(reference, dict):
        return False
    if set(reference) == {"logical_input"}:
        return reference["logical_input"] in structure.get("logical_inputs", {})
    targets = structure["targets"]
    return (set(reference) == {"target", "file"} and reference["target"] in targets
            and reference["file"] in targets[reference["target"]]["outputs"])


def _valid_target(attempt, local, target):
    structure = attempt["structure"]
    if not isinstance(local, str) or not is_valid_name(local) or local.startswith("gwflow_"):
        return False
    image = target["image"]
    if image is not None and not (isinstance(image, str) and image in structure["inputs"]):
        return False
    generation = attempt["executions"][local]
    if not valid_identifier(generation) or attempt["jobs"][local] != execution_job_name(attempt["task"], local, generation):
        return False
    return _valid_target_files(target, structure) and valid_command(attempt["commands"][local], target, local)


def _valid_target_files(target, structure):
    image = target["image"]
    inputs, outputs = target["inputs"], target["outputs"]
    if not isinstance(inputs, list) or not all(_valid_reference(ref, structure) for ref in inputs):
        return False
    if not isinstance(outputs, list) or not outputs or any(relative_path(path) != path for path in outputs):
        return False
    validate_destinations(outputs)
    return staging_layout.valid_layout(target.get("staged", {}), inputs if image is not None else [], outputs)


def _valid_retained(retained, targets):
    for name, item in retained.items():
        if (not isinstance(name, str) or not name or item["target"] not in targets
                or item["source"] not in targets[item["target"]]["outputs"]
                or relative_path(item["path"]) != item["path"]):
            return False
    validate_destinations([item["path"] for item in retained.values()])
    return True


def _valid_composite(attempt, structure):
    children = structure["children"]
    return (set(structure) - {"exposed_producers"} == {"inputs", "children", "targets", "retained"}
            and structure["targets"] == {} and attempt["commands"] == {} and attempt["executions"] == {}
            and attempt["result_dir"] is None and "repair_from" not in attempt
            and isinstance(children, list) and children == sorted(set(children))
            and all(valid_task_name(child) and child.rpartition("/")[0] == attempt["task"] for child in children)
            and all(isinstance(name, str) and name and isinstance(ref, dict) and _valid_input(ref)
                    and ref["task"] in children for name, ref in structure["retained"].items()))


def valid_attempt(attempt):
    """Reject incomplete or incompatible records before using any stored paths."""
    try:
        structure = attempt["structure"]
        targets = structure["targets"]
        if not _valid_producers(attempt, structure) or not _valid_generations(attempt, targets):
            return False
        if not all(_valid_target(attempt, local, target) for local, target in targets.items()):
            return False
        if is_composite(structure):
            if not _valid_composite(attempt, structure):
                return False
        elif (not targets or not _valid_retained(structure["retained"], targets)
              or relative_path(attempt["result_dir"]) != attempt["result_dir"]):
            return False
        ordered_targets(structure)
        for local, generation in (("gwflow_prepare", "preparation"), ("gwflow_complete", "operation")):
            if attempt["jobs"][local] != execution_job_name(attempt["task"], local, attempt[generation]):
                return False
        expected = definition_fingerprint(structure, attempt["commands"], attempt["command_tracking"])
        return attempt["fingerprint"] == expected
    except (KeyError, TypeError, ValueError, AttributeError, WorkflowError):
        return False
