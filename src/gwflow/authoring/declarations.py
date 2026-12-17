"""Compile registered Task declarations into canonical structure and tracked commands."""

import json
import os
from dataclasses import dataclass

from gwf.exceptions import WorkflowError

from gwflow.authoring.dependency_graph import is_composite, ordered_targets
from gwflow.authoring.shell_templates import Command
from gwflow.authoring.workflow import CompositeTask, RetainedOutput, TargetOutput
from gwflow.inputs import staging_layout
from gwflow.inputs.declared_paths import declared_path
from gwflow.inputs.image_references import binding, validate_executors
from gwflow.inputs.logical import LogicalInput
from gwflow.storage.relative_paths import relative_path, validate_destinations


def _handle_key(value):
    # Workflows can compare equal by content and are unhashable. Handles
    # belong to exactly the namespace that issued them.
    return id(value.workflow), value.task_name, value.name


@dataclass
class _Scope:
    """Resolve local handles and the inputs admitted by the enclosing Task."""

    owner: object
    prefix: str = ""
    incoming: dict | None = None

    def reference(self, value, store):
        if isinstance(value, RetainedOutput):
            if value.workflow is self.owner:
                child = self.owner._task_declarations.get(value.task_name)
                if child is None or value.name not in child.retained:
                    raise WorkflowError("Retained input must name a registered output in this Workflow")
                return {"task": self.prefix + value.task_name, "output": value.name}
            if self.incoming is not None and _handle_key(value) in self.incoming:
                return self.incoming[_handle_key(value)]
            raise WorkflowError("Foreign or private retained input must be declared at every Task boundary")
        path = declared_path(value, store.working_dir)
        if self.incoming is not None and path not in self.incoming:
            raise WorkflowError(f"Undeclared composite Task boundary input: {path}")
        return path


def workflow_declarations(workflow, store):
    """Compile each instance in its own namespace, preserving public mappings."""
    declared = {}

    def visit(scope):
        for local, task in scope.owner._task_declarations.items():
            name = scope.prefix + local
            if not isinstance(task, CompositeTask):
                declared[name] = declarations(task, store, workflow, scope=scope)
                continue
            incoming = {}
            for value in task.inputs:
                reference = scope.reference(value, store)
                incoming[_handle_key(value) if isinstance(value, RetainedOutput) else reference] = reference
            nested = _Scope(task, name + "/", incoming)
            structure = {
                "inputs": sorted(incoming.values(), key=lambda item: json.dumps(item, sort_keys=True)),
                "children": sorted(nested.prefix + child for child in task._task_declarations),
                "targets": {},
                "retained": {key: nested.reference(value, store) for key, value in task.retained.items()},
            }
            declared[name] = structure, {}
            visit(nested)

    visit(_Scope(workflow))
    for structure, _ in declared.values():
        # Bind the reader directly to every crossed attempt. In particular,
        # an omitted reader must still protect the ordinary installation.
        exposed = set()
        for reference in structure["inputs"]:
            if isinstance(reference, dict):
                while is_composite(producer := declared[reference["task"]][0]):
                    reference = producer["retained"][reference["output"]]
                    exposed.add(reference["task"])
        if exposed:
            structure["exposed_producers"] = sorted(exposed)
    return declared


def _target_reference(task, reference):
    if (not isinstance(reference, TargetOutput) or reference.target not in task.targets.values()
            or reference.filename not in reference.target.outputs):
        raise WorkflowError("Target reference is not a declared input or output of its owning Task")
    return {"target": reference.target.name, "file": reference.filename}


def _local_input_reference(task, value, store, scope):
    if isinstance(value, TargetOutput):
        return _target_reference(task, value)
    if isinstance(value, LogicalInput):
        if task._logical_inputs.get(value.name) is not value:
            raise WorkflowError(f"Logical input {value.name!r} must belong to the target's Task")
        return {"logical_input": value.name}
    return scope.reference(value, store)


def declarations(task, store, workflow, *, scope=None):
    """Canonical logical structure and commands; generated paths never enter."""
    scope = scope or _Scope(workflow)
    validate_executors(task, workflow)
    boundary = []
    for value in task.inputs:
        reference = scope.reference(value, store)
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
            reference = _local_input_reference(task, value, store, scope)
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
            overrides = {path: _local_input_reference(task, value, store, scope)
                         for path, value in target.stage_as.items()}
            layout = staging_layout.input_layout(
                incoming, outputs,
                lambda ref: workflow._task_at(ref["task"])._retained_path(ref["output"]), overrides)
            if layout:
                targets[name]["staged"] = layout
        if isinstance(target.spec, str):
            commands[name] = {"literal": target.spec}
        elif isinstance(target.spec, Command):
            bindings = {}
            for slot, reference in target.spec.bindings.items():
                if isinstance(reference, (str, os.PathLike, RetainedOutput, LogicalInput)):
                    alias = _local_input_reference(task, reference, store, scope)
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
