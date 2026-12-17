"""Validate dependency order within and between Tasks."""

from gwf.exceptions import WorkflowError


def is_composite(structure):
    """Even a composite without children has a child membership declaration."""
    return "children" in structure


def predecessors(attempt, local):
    if local == "gwflow_prepare":
        return []
    if local == "gwflow_complete":
        if is_composite(attempt["structure"]):
            return ["gwflow_prepare"]
        return sorted(attempt["executions"])
    return ["gwflow_prepare", *target_dependencies(attempt["structure"], local)]


def target_dependencies(structure, local):
    return sorted({reference["target"] for reference in structure["targets"][local]["inputs"]
                   if isinstance(reference, dict) and "target" in reference})


def producer_names(structure, *, include_exposed=True):
    producers = {reference["task"] for reference in structure["inputs"] if isinstance(reference, dict)}
    if include_exposed:
        producers.update(structure.get("exposed_producers", ()))
    return sorted(producers.union(structure.get("children", ())))


def ordered_targets(structure):
    return _dependency_order({local: set(target_dependencies(structure, local)) for local in structure["targets"]}, "Task target")


def ordered_tasks(declared):
    return _dependency_order({name: set(producer_names(structure)) for name, (structure, _) in declared.items()}, "Task")


def _dependency_order(remaining, kind):
    ordered = []
    while remaining:
        ready = sorted(local for local, dependencies in remaining.items() if not dependencies)
        if not ready:
            raise WorkflowError(f"{kind} dependency graph contains a cycle")
        ordered.extend(ready)
        for local in ready:
            del remaining[local]
        for dependencies in remaining.values():
            dependencies.difference_update(ready)
    return ordered
