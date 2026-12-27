"""Preview the lifetime of each child-owned Retained output."""

from collections import defaultdict
from functools import cache, cached_property

from gwf.backends.exceptions import BackendError
from gwf.exceptions import WorkflowError

from gwflow.attempts import output_cleanup
from gwflow.attempts.validation import definition_fingerprint
from gwflow.authoring.dependency_graph import is_composite
from gwflow.execution.cleanup_eligibility import CleanupObservation, OutputObservation, observe
from gwflow.inspection import observation_cache
from gwflow.planning.next_action import definition_change
from gwflow.storage import owned_files
from gwflow.submissions import activity_checks
from gwflow.submissions.observations import CleanupJobs, cleanup_scheduler, observe_for_plan
from gwflow.supervision.inspection_client import InspectionProcess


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
    for (key, path), (output, _) in outputs.items():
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


def _check_declarations(ctx, store, checks):
    """Mappings may depend on imported modules or external configuration."""
    inspection = InspectionProcess((ctx.inspection_options(), ()), module="gwflow.cleanup_snapshot",
                                   command="clean-snapshot")
    try:
        inspection.process.wait()
        snapshot, failure, _ = inspection.outcome()
        if failure or snapshot is None:
            raise WorkflowError(f"Cannot recheck cleanup declarations: {failure}")
        if (snapshot["owner"] != store.owner or snapshot["destinations"] != checks.destinations
                or snapshot["definitions"] != checks.definitions):
            raise WorkflowError("Workflow declarations changed during cleanup, repeat the preview")
    finally:
        inspection.close()


class OutputChecks:
    """Discover reader bindings once under the submission guard.

    Only a submitting frontend can add attempts, replace selections, change
    bindings or assign destinations. Workers can still publish job outcomes
    and installations. Never share those observations across decisions.
    """

    def __init__(self, store, inventory, observations, destinations):
        self.destinations = destinations
        self.inventory = inventory
        self.outputs = {}
        owners = set()
        for index, item in enumerate(observations):
            attempt = item.attempt
            if item.explicit or "/" not in attempt["task"] or is_composite(attempt["structure"]):
                continue
            key = attempt["task"], attempt["attempt"]
            owners.add(key)
            for output, retained in attempt["structure"]["retained"].items():
                path = store.result_dir(attempt) / retained["path"]
                self.outputs[key, path] = output, index
        self.readers = _readers(store, inventory.history, owners) if owners else {}

    @cached_property
    def definitions(self):
        return {name: definition_fingerprint(task.structure, task.commands, True)
                for name, task in self.inventory.tasks.items()}

    def preview(self, store, observations, ctx):
        jobs = _scheduler_jobs(store, self.inventory, observations, self.outputs, self.readers)
        with cleanup_scheduler(ctx, jobs) as backend:
            for index, item in enumerate(observations):
                observations[index] = observe(store, item.attempt, backend, ctx,
                                              explicit=item.explicit, inventory=self.inventory)
            if self.outputs:
                _preview_outputs(store, self.inventory, observations, self.outputs, self.readers, backend, ctx)

    def recheck(self, store, attempt, path, ctx):
        key = attempt["task"], attempt["attempt"]
        output, _ = self.outputs[key, path]
        outputs = {(key, path): (output, 0)}
        boundary = _boundary(self.inventory.tasks, attempt["task"], output)
        checked = CleanupObservation(attempt, "keep", "")
        jobs = _scheduler_jobs(store, self.inventory, [checked], outputs, self.readers)
        with cleanup_scheduler(ctx, jobs) as backend:
            versions = {identity: store.records(self.inventory.history[identity]).version()
                        for identity in self._involved_attempts(key, output, boundary)}
            _preview_outputs(store, self.inventory, [checked], outputs, self.readers, backend, ctx)
        # A scheduler query can block while the author changes a public mapping.
        _check_declarations(ctx, store, self)
        decision = checked.outputs[0]
        if decision.action == "eligible" or decision.resume == "remove":
            if decision.resume == "remove":
                store = store.checking_cleanup(attempt, str(path.relative_to(store.result_dir(attempt))))
            self._verify_attempts(store, versions, boundary)
        return decision

    def _involved_attempts(self, key, output, boundary):
        owner, identifier = key
        involved = self.readers[owner, identifier, output] | {key}
        if boundary is not None:
            for name, task in _completion_tasks(self.inventory.tasks, [boundary]):
                if task is not None and task.attempt is not None:
                    involved.add((name, task.attempt["attempt"]))
        return involved

    @observation_cache.observation()
    def _verify_attempts(self, store, versions, boundary):
        # Recheck the selected graph after scheduler and declaration waits.
        # A worker publication invalidates that decision, even if the same
        # attempt remains selected. Omitted readers can have older attempts.
        for name in {name for name, _ in versions}:
            if store.recorded_current(name) != self.inventory.current[name]:
                raise WorkflowError(f"Task attempt changed during output cleanup: {name}")
        for key, version in versions.items():
            attempt = self.inventory.history[key]
            records = store.records(attempt)
            with records.access(verify_attempt_files=True):
                if records.version() != version or store.read(attempt, "attempt.json", "attempt") != attempt:
                    raise WorkflowError(f"Task evidence changed during output cleanup: {key[0]}")
        # Live inputs and installed files can change without any publication.
        if not store.execution_ready(self.inventory.current[boundary]):
            raise WorkflowError(f"Completion changed during output cleanup: {boundary}")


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

    for (key, path), (output, index) in outputs.items():
        observations[index].outputs.append(decide(key, output, path))
