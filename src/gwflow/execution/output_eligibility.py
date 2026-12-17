"""Preview the lifetime of each child-owned Retained output."""

from collections import defaultdict
from functools import cache

from gwf.backends.exceptions import BackendError
from gwf.exceptions import WorkflowError

from gwflow.attempts import output_cleanup
from gwflow.authoring.dependency_graph import is_composite
from gwflow.execution.cleanup_eligibility import OutputObservation
from gwflow.planning.next_action import definition_change
from gwflow.storage import owned_files
from gwflow.submissions import activity_checks
from gwflow.submissions.observations import observe_for_plan


def _boundary(tasks, owner, output):
    """Follow all aliases until none crosses the next boundary."""
    names = {output}
    while parent := owner.rpartition("/")[0]:
        mappings = tasks[parent].structure["retained"]
        names = {name for name, source in mappings.items()
                 if source["task"] == owner and source["output"] in names}
        if not names:
            return parent
        owner = parent
    return None


def _check_completion(store, tasks, boundary, backend, ctx):
    """Validate durable results first, then current declarations and scheduler outcomes."""
    attempt = tasks[boundary].attempt
    if attempt is None:
        return f"{boundary} has no recorded attempt"
    if not store.execution_ready(attempt):
        return f"{boundary} requires successful Completion and record compaction"
    remaining = [boundary]
    checked = set()
    while remaining:
        name = remaining.pop()
        if name in checked:
            continue
        task = tasks[name]
        # execution_ready has checked the entire completed dependency graph.
        task.compare_by_logical_identity = True
        change = definition_change(store, task, tasks, force_option=None, initializing=False)
        if change:
            raise WorkflowError(f"{name}: {change[1]}")
        jobs = observe_for_plan(store, task.attempt, backend, ctx, for_submission=True)
        completion = jobs["gwflow_complete"]
        if completion.state != "complete":
            raise WorkflowError(f"{name} Completion is {completion.state}: {completion.submission}")
        checked.add(name)
        remaining.extend(task.attempt["producers"])


def _readers(store, history, owners):
    """Only recorded inputs consume a file. Child membership alone does not."""
    readers = defaultdict(set)
    for key, attempt in history.items():
        if not owners.intersection(attempt["producers"].items()):
            continue
        for reference in attempt["structure"]["inputs"]:
            if isinstance(reference, dict):
                producer, output = store.retained_output(attempt, reference, history=history)
                readers[producer["task"], producer["attempt"], output].add(key)
    return readers


def preview(store, inventory, observations, backend, ctx):
    owners = {(item.attempt["task"], item.attempt["attempt"]): item for item in observations
              if "/" in item.attempt["task"] and not is_composite(item.attempt["structure"])}
    if not owners:
        return
    readers = _readers(store, inventory.history, set(owners))

    @cache
    def installation(key):
        attempt = inventory.history[key]
        return output_cleanup.InstallationCleanup(store, attempt, store.completion_manifest(attempt))

    @cache
    def conflict(role, key):
        try:
            jobs = activity_checks.activity(store, inventory.history[key], backend, ctx)
        except (WorkflowError, BackendError, OSError) as error:
            return f"unresolved {role} {key[0]}: {error}"
        if jobs:
            status = "unresolved" if any(job.state == "uncertain" for job in jobs) else "active"
            return f"{status} {role} {key[0]}: " + ", ".join(job.submission for job in jobs)
        return None

    @cache
    def incomplete(boundary):
        try:
            return _check_completion(store, inventory.tasks, boundary, backend, ctx)
        except (WorkflowError, BackendError, OSError) as error:
            return f"{boundary} lacks valid Completion: {error}"

    def decide(key, output, path):
        owner, identifier = key
        task = inventory.tasks.get(owner)
        if task is None:
            return OutputObservation(path, "keep", "owner no longer declared")
        if task.attempt != inventory.history[key]:
            return OutputObservation(path, "keep", "superseded attempt")
        relative = str(path.relative_to(store.result_dir(task.attempt)))
        try:
            cleanup = installation(key)
            entry = cleanup.files.get(relative)
            detached = entry and output_cleanup.detached(path, entry)
        except (WorkflowError, OSError) as error:
            return OutputObservation(path, "uncertain", f"unresolved output cleanup: {error}")
        if detached and entry["state"] == "removed":
            return OutputObservation(path, "already_removed", "confirmed removal from this installation")
        if detached and not owned_files.exists(output_cleanup.temporary(path, entry)):
            # The unlink already happened. Reconcile the outcome even if new
            # declarations would prohibit a deletion today.
            return OutputObservation(path, "uncertain", "repeat --delete to confirm the prior removal", resume="confirm")

        def keep(reason):
            if detached:
                return OutputObservation(path, "uncertain", f"removal unfinished: {reason}")
            return OutputObservation(path, "keep", reason)

        boundary = _boundary(inventory.tasks, owner, output)
        if boundary is None:
            return keep("exposed to the Workflow")
        if reason := incomplete(boundary) or conflict("producer", key):
            return keep(reason)
        consumers = sorted(readers[owner, identifier, output])
        for reader in consumers:
            if reason := conflict("reader", reader):
                return keep(reason)
        if consumers:
            return keep("consumed by " + ", ".join(sorted({name for name, _ in consumers})))
        if detached:
            return OutputObservation(path, "uncertain", "repeat --delete to finish removal", resume="remove")
        if not cleanup.manifest or output_cleanup.identity(path) != cleanup.manifest.get("files", {}).get(relative):
            return OutputObservation(path, "keep", "installed file identity unavailable or changed")
        return OutputObservation(path, "eligible", f"internal to {boundary}, Completion checked, no consumers")

    for key, item in owners.items():
        for output, retained in item.attempt["structure"]["retained"].items():
            path = store.result_dir(item.attempt) / retained["path"]
            item.outputs.append(decide(key, output, path))
