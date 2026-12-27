"""Preview the lifetime of each child-owned Retained output."""

from collections import defaultdict
from functools import cache

from gwf.backends.exceptions import BackendError
from gwf.exceptions import WorkflowError

from gwflow.attempts import output_cleanup
from gwflow.authoring.dependency_graph import is_composite
from gwflow.execution.cleanup_eligibility import OutputObservation, observe
from gwflow.planning.next_action import definition_change
from gwflow.storage import owned_files
from gwflow.submissions import activity_checks
from gwflow.submissions.observations import CleanupJobs, cleanup_scheduler, observe_for_plan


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


def _completion_tasks(tasks, boundaries):
    """Walk each boundary's current producers once, including missing declarations."""
    remaining = list(boundaries)
    checked = set()
    while remaining:
        name = remaining.pop()
        if name in checked:
            continue
        checked.add(name)
        task = tasks.get(name)
        yield name, task
        if task is not None and task.attempt is not None:
            remaining.extend(task.attempt["producers"])


def _check_completion(store, tasks, boundary, backend, ctx):
    """Validate durable results first, then current declarations and scheduler outcomes."""
    attempt = tasks[boundary].attempt
    if attempt is None:
        return f"{boundary} has no recorded attempt"
    if not store.execution_ready(attempt):
        return f"{boundary} requires successful Completion and record compaction"
    for name, task in _completion_tasks(tasks, [boundary]):
        if task is None or task.attempt is None:
            return f"{name} has no recorded attempt"
        # execution_ready has checked the entire completed dependency graph.
        task.compare_by_logical_identity = True
        change = definition_change(store, task, tasks, force_option=None, initializing=False)
        if change:
            raise WorkflowError(f"{name}: {change[1]}")
        jobs = observe_for_plan(store, task.attempt, backend, ctx, for_submission=True)
        completion = jobs["gwflow_complete"]
        if completion.state != "complete":
            raise WorkflowError(f"{name} Completion is {completion.state}: {completion.submission}")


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


def _prior_removal(path, cleanup):
    entry = cleanup.files.get(str(path.relative_to(cleanup.directory)))
    if not entry or not output_cleanup.detached(path, entry):
        return False, None
    if entry["state"] == "removed":
        return True, OutputObservation(path, "already_removed", "confirmed removal from this installation")
    if not owned_files.exists(output_cleanup.staged_file(path, entry)):
        # The unlink already happened. Reconcile it even if new declarations
        # would prohibit a deletion today.
        return True, OutputObservation(path, "uncertain", "repeat --delete to confirm the prior removal", resume="confirm")
    return True, None


def _needs_output_check(store, attempt, path):
    """Only a hint for batching. Decide again with fresh installation evidence."""
    try:
        if owned_files.exists(path):
            return True
        cleanup = output_cleanup.InstallationCleanup(store, attempt, store.completion_manifest(attempt))
        _, prior = _prior_removal(path, cleanup)
        return prior is None
    except (WorkflowError, OSError):
        return False


def _scheduler_jobs(store, inventory, observations, outputs, readers):
    """Include activity for selected work and readers, and current producer Completion."""
    activity = {(item.attempt["task"], item.attempt["attempt"]) for item in observations
                if item.explicit or inventory.current[item.attempt["task"]] == item.attempt}
    boundaries = set()
    for key, output, path in outputs:
        owner, identifier = key
        if owner in inventory.tasks and inventory.current[owner]["attempt"] == identifier:
            boundary = _boundary(inventory.tasks, owner, output)
            if boundary is not None and _needs_output_check(store, inventory.history[key], path):
                boundaries.add(boundary)
                activity.update(readers[owner, identifier, output])
    for key in activity:
        yield CleanupJobs(inventory.history[key], include_history=True)
    for name, task in _completion_tasks(inventory.tasks, boundaries):
        if task is not None and task.attempt is not None and (name, task.attempt["attempt"]) not in activity:
            yield CleanupJobs(task.attempt, include_history=False)


def preview(store, inventory, observations, ctx, *, target=None):
    """Inspect selected work and its outputs together, or recheck one installation."""
    owners = {(item.attempt["task"], item.attempt["attempt"]): index for index, item in enumerate(observations)
              if not item.explicit and "/" in item.attempt["task"] and not is_composite(item.attempt["structure"])}
    outputs = {}
    for key, index in owners.items():
        attempt = observations[index].attempt
        for output, retained in attempt["structure"]["retained"].items():
            path = store.result_dir(attempt) / retained["path"]
            if target is None or path == target:
                outputs[key, output, path] = index
    readers = _readers(store, inventory.history, set(owners)) if owners else {}
    jobs = _scheduler_jobs(store, inventory, observations, outputs, readers)
    with cleanup_scheduler(ctx, jobs) as backend:
        if target is None:
            for index, item in enumerate(observations):
                observations[index] = observe(store, item.attempt, backend, ctx,
                                              explicit=item.explicit, inventory=inventory)
        if outputs:
            _preview_outputs(store, inventory, observations, outputs, readers, backend, ctx)


def _preview_outputs(store, inventory, observations, outputs, readers, backend, ctx):

    @cache
    def installation(key):
        attempt = inventory.history[key]
        return output_cleanup.InstallationCleanup(store, attempt, store.completion_manifest(attempt))

    @cache
    def conflict(role, key):
        attempt = inventory.history[key]
        try:
            # An omitted reader can still be retried. A superseded attempt
            # cannot, but its earlier submissions still require inactivity.
            finished = True
            if role == "reader" and inventory.current[key[0]] == attempt:
                current = observe_for_plan(store, attempt, backend, ctx, for_submission=True)
                finished = current["gwflow_complete"].state == "complete" and store.compaction_succeeded(attempt)
            jobs = activity_checks.activity(store, attempt, backend, ctx)
            if jobs:
                status = "unresolved" if any(job.state == "uncertain" for job in jobs) else "active"
                return f"{status} {role} {key[0]}: " + ", ".join(job.submission for job in jobs)
            if not finished:
                return f"unfinished reader {key[0]}"
        except (WorkflowError, BackendError, OSError) as error:
            return f"unresolved {role} {key[0]}: {error}"
        return None

    @cache
    def incomplete(boundary, resuming):
        try:
            inspection = store
            if resuming:
                key, relative = resuming
                inspection = store.checking_cleanup(inventory.history[key], relative)
            return _check_completion(inspection, inventory.tasks, boundary, backend, ctx)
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
            detached, prior = _prior_removal(path, cleanup)
        except (WorkflowError, OSError) as error:
            return OutputObservation(path, "uncertain", f"unresolved output cleanup: {error}")
        if prior is not None:
            return prior

        def keep(reason):
            if detached:
                return OutputObservation(path, "uncertain", f"removal unfinished: {reason}")
            return OutputObservation(path, "keep", reason)

        boundary = _boundary(inventory.tasks, owner, output)
        if boundary is None:
            return keep("exposed to the Workflow")
        resuming = (key, relative) if detached else None
        if reason := incomplete(boundary, resuming) or conflict("producer", key):
            return keep(reason)
        consumers = sorted(readers[owner, identifier, output])
        for reader in consumers:
            if reason := conflict("reader", reader):
                return keep(reason)
        if detached:
            return OutputObservation(path, "uncertain", "repeat --delete to finish removal", resume="remove")
        if not cleanup.manifest or output_cleanup.identity(path) != cleanup.manifest.get("files", {}).get(relative):
            return OutputObservation(path, "keep", "installed file identity unavailable or changed")
        status = "readers finished" if consumers else "no consumers"
        return OutputObservation(path, "eligible", f"internal to {boundary}, Completion checked, {status}")

    for (key, output, path), index in outputs.items():
        observations[index].outputs.append(decide(key, output, path))
