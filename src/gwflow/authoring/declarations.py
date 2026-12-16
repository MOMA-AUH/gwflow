"""Compile registered Task declarations into canonical structure and tracked commands."""

import json
import os

from gwf.exceptions import WorkflowError

from gwflow.authoring.dependency_graph import ordered_targets
from gwflow.authoring.shell_templates import Command
from gwflow.authoring.workflow import RetainedOutput, TargetOutput
from gwflow.inputs import staging_layout
from gwflow.inputs.declared_paths import declared_path
from gwflow.inputs.image_references import binding, validate_executors
from gwflow.inputs.logical import LogicalInput
from gwflow.storage.relative_paths import relative_path, validate_destinations


def _boundary_reference(value, store, workflow):
    if isinstance(value, RetainedOutput):
        if (value.workflow is not workflow or value.task_name not in workflow._task_declarations
                or value.name not in workflow._task_declarations[value.task_name].retained):
            raise WorkflowError("Retained input must name a registered output in this Workflow")
        return {"task": value.task_name, "output": value.name}
    return declared_path(value, store.working_dir)


def _target_reference(task, reference):
    if (not isinstance(reference, TargetOutput) or reference.target not in task.targets.values()
            or reference.filename not in reference.target.outputs):
        raise WorkflowError("Target reference is not a declared input or output of its owning Task")
    return {"target": reference.target.name, "file": reference.filename}


def _local_input_reference(task, value, store, workflow):
    if isinstance(value, TargetOutput):
        return _target_reference(task, value)
    if isinstance(value, LogicalInput):
        if task._logical_inputs.get(value.name) is not value:
            raise WorkflowError(f"Logical input {value.name!r} must belong to the target's Task")
        return {"logical_input": value.name}
    return _boundary_reference(value, store, workflow)


def declarations(task, store, workflow):
    """Canonical logical structure and commands; generated paths never enter."""
    validate_executors(task, workflow)
    boundary = []
    for value in task.inputs:
        reference = _boundary_reference(value, store, workflow)
        if reference not in boundary:
            boundary.append(reference)
    if not task.targets:
        raise WorkflowError("Managed Tasks require at least one target")
    targets = {}
    commands = {}
    for name, target in sorted(task.targets.items()):
        if target.name != name:
            raise WorkflowError("A target's local name cannot change after declaration")
        if not target.outputs:
            raise WorkflowError(f"Task has outputless inner target {name!r}")
        outputs = [relative_path(path) for path in target.outputs]
        validate_destinations(outputs)
        incoming = []
        for value in target.inputs:
            reference = _local_input_reference(task, value, store, workflow)
            if not isinstance(value, (TargetOutput, LogicalInput)) and reference not in boundary:
                raise WorkflowError(f"Target {name!r} uses an undeclared Task boundary input")
            if reference not in incoming:
                incoming.append(reference)
        incoming.sort(key=lambda item: json.dumps(item, sort_keys=True))
        targets[name] = {"inputs": incoming, "outputs": sorted(outputs)}
        targets[name]["image"] = None
        if target.image is not None:
            alias = binding(target.image, store.working_dir)
            targets[name]["image"] = alias
            overrides = {path: _local_input_reference(task, value, store, workflow)
                         for path, value in target.stage_as.items()}
            layout = staging_layout.input_layout(incoming, outputs, lambda reference:
                                          workflow._task_declarations[reference["task"]].retained[reference["output"]][1],
                                          overrides)
            if layout:
                targets[name]["staged"] = layout
        if isinstance(target.spec, str):
            commands[name] = {"literal": target.spec}
        elif isinstance(target.spec, Command):
            bindings = {}
            for slot, reference in target.spec.bindings.items():
                if isinstance(reference, (str, os.PathLike, RetainedOutput, LogicalInput)):
                    alias = _local_input_reference(task, reference, store, workflow)
                    if alias not in incoming:
                        raise WorkflowError(f"Command binding {slot!r} is not a declared target input")
                    bindings[slot] = {"external": alias} if isinstance(alias, str) else alias
                    continue
                resolved = _target_reference(task, reference)
                if reference.target is not target and resolved not in incoming:
                    raise WorkflowError(f"Command binding {slot!r} is not a declared input or output of {name!r}")
                bindings[slot] = resolved
            commands[name] = {"template": target.spec.template, "bindings": bindings}
        else:
            raise WorkflowError("A target command must be literal text or shell(template, **bindings)")
    retained = {}
    for name, (source, path) in sorted(task.retained.items()):
        if source.target not in task.targets.values() or source.filename not in source.target.outputs:
            raise WorkflowError(f"Retained output {name!r} has an undeclared source")
        retained[name] = {"target": source.target.name, "source": source.filename, "path": relative_path(path)}
    validate_destinations([item["path"] for item in retained.values()])
    for target in targets.values():
        if target["image"] is not None and target["image"] not in boundary:
            boundary.append(target["image"])
    boundary.sort(key=lambda item: json.dumps(item, sort_keys=True))
    structure = {"inputs": boundary, "targets": targets, "retained": retained}
    if task._logical_inputs:
        structure["logical_inputs"] = {name: value.selection(store.working_dir) for name, value in task._logical_inputs.items()}
    ordered_targets(structure)
    return structure, commands
