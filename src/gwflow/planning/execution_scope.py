"""Validate the whole workflow and select requested Tasks and their producers."""

import os
from pathlib import Path
from uuid import UUID

from gwf.exceptions import WorkflowError
from gwf.log_storage import get_log_paths, get_logs_dir

from gwflow.attempts import submission_records
from gwflow.attempts.identifiers import valid_identifier
from gwflow.attempts.store import Store
from gwflow.attempts.validation import execution_job_name
from gwflow.authoring.declarations import workflow_declarations
from gwflow.authoring.dependency_graph import ordered_tasks, producer_names
from gwflow.authoring.names import public_job_name
from gwflow.authoring.workflow import lifecycle_jobs
from gwflow.inputs import external_files
from gwflow.planning.selection import task_selection
from gwflow.submissions.log_paths import check_log_alias


def _possible_log_directories(directory, levels):
    # gwf shards log files by two hex digits. An existing shard can be a
    # separate mount. Future shards inherit their nearest parent's filesystem.
    if levels:
        children = [child for child in directory.glob("[0-9a-f]") if child.is_dir()]
        for child in children:
            yield from _possible_log_directories(child, levels - 1)
        if len(children) == 16:
            return
    yield directory


def _check_submission_collisions(store, workflow, scheduler_dir):
    # Only names ending in two generation IDs can shadow an exact Submission.
    # Avoid reading all historical attempts for ordinary names.
    candidates = set()
    for name in (*workflow._tasks, *workflow._job_owners):
        parts = name.rsplit("__", 2)
        if len(parts) == 3 and valid_identifier(parts[1]) and valid_identifier(parts[2]):
            candidates.add(name)
    if candidates:
        # A separate workflow store can share this scheduler's log paths.
        for public in candidates & workflow._job_owners.keys():
            for path in get_log_paths(scheduler_dir, public):
                check_log_alias(path, public)
        for attempt in store.recorded_attempts():
            for intent in submission_records.recorded_intents(store, attempt):
                if intent["submission"] in candidates:
                    raise WorkflowError(f"Name {intent['submission']!r} collides with a recorded Submission "
                                        f"of Task {attempt['task']!r}")


def _validate_log_filenames(working_dir, workflow, scope):
    # All job names are ASCII and every exact Submission adds two UUIDs in hex.
    # Checking the longest public name covers every job in the Execution scope.
    jobs = ((name, local) for name, (structure, _) in scope.items()
            for local in lifecycle_jobs(structure["targets"]))
    longest = max(jobs, key=lambda job: len(public_job_name(*job)), default=None)
    if longest is None:
        return
    name, local = longest
    public = public_job_name(name, local)
    identifier = UUID(int=0).hex
    submission = submission_records.submission_name(execution_job_name(name, local, identifier), identifier)
    directory = get_logs_dir(Path(working_dir))
    levels = 2 if directory.is_dir() else 0
    while not directory.exists():
        directory = directory.parent
    limits = (os.pathconf(path, "PC_NAME_MAX") for path in _possible_log_directories(directory, levels))
    limit = min((value for value in limits if value >= 0), default=None)
    for job in (public, submission):
        for path in get_log_paths(working_dir, job):
            size = len(os.fsencode(path.name))
            if limit is not None and size > limit:
                names = ["Task alias"]
                if workflow._naming_at(name).key is not None:
                    names.append("Instance key")
                if local in scope[name][0]["targets"]:
                    names.append("local target name")
                raise WorkflowError(f"Job {public!r} needs a {size}-byte log filename "
                                    f"(filesystem limit {limit} bytes). Use a shorter " + " or ".join(names) + ".")


def validated_declarations(workflow, store):
    if workflow.targets.keys() != workflow._job_owners.keys():
        raise WorkflowError("Every computation target in gwflow.Workflow must belong to a registered Task")
    declared = workflow_declarations(workflow, store)
    order = ordered_tasks(declared)
    if workflow._has_composites:
        # A missing file inside managed storage is still a private path.
        # Non-strict realpath leaves unresolvable links for the selected
        # Task's runtime checks, while resolving aliases of managed roots.
        paths = {Path(alias) for structure, _ in declared.values()
                 for alias in external_files.external_paths(structure)}
        for path in sorted(paths):
            external_files.validate_location(path, Path(os.path.realpath(path)), store.locations)
        store.validate_result_ownership(workflow._result_dirs)
    return declared, order


def execution_scope(workflow, ctx, selectors, command, *, force=False):
    store = Store.for_workflow(workflow)
    if command == "run":
        store.check_scheduler_directory(ctx.working_dir)
    declared, order = validated_declarations(workflow, store)
    selected_names = task_selection(declared, selectors)
    scope = set(selected_names)
    # Validate the entire graph first, then include upstream dependencies by
    # walking backward through its dependency order.
    for name in reversed(order):
        if name in scope:
            structure = declared[name][0]
            scope.update(producer_names(structure))
            # Parents precede children in this walk. Only child membership
            # propagates force, even when the subtree has other producers.
            if force and name in selected_names:
                selected_names.update(structure.get("children", ()))
    if workflow._has_composites and command == "wait":
        raise WorkflowError(f"Composite Tasks do not yet support {command}. Use gwflow run --dry-run")
    declarations = {name: declared[name] for name in order if name in scope}
    if command == "run":
        _validate_log_filenames(ctx.working_dir, workflow, declarations)
        _check_submission_collisions(store, workflow, ctx.working_dir)
    return store, selected_names, declarations
