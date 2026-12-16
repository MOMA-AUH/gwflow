"""Initialize and admit only the jobs selected by a managed lifecycle plan."""

import os
import shlex
import sys

from gwf import Target
from gwf.core import get_spec_hashes
from gwf.exceptions import WorkflowError
from gwf.log_storage import get_log_paths

from gwflow.storage import owned_files as _files
from gwflow.inspection import observation_cache as _observations
from . import admission, transfer
from gwflow.backends.factory import create_backend
from gwflow.display.activity import activity as report_activity
from gwflow.authoring.dependency_graph import producer_names



def _job(store, attempt, local, workflow, intent):
    finishing = local == "gwflow_complete"
    preparing = local == "gwflow_prepare"
    computing = not (finishing or preparing)
    declaration = workflow._task_declarations[attempt["task"]]
    command = [sys.executable, "-m", "gwflow.execution", str(store.owner_path),
               attempt["task"], attempt["attempt"], "finish" if finishing else "prepare" if preparing else "execute", intent["admission"]]
    if computing:
        command.append(local)
    options = ({**workflow.defaults, **workflow.completion_defaults} if finishing
               else {**workflow.defaults, **workflow.preparation_defaults} if preparing
               else declaration.targets[local].options)
    kwargs = {}
    if computing and declaration.targets[local].executor is not None:
        kwargs["executor"] = declaration.targets[local].executor
    elif workflow.executor is not None:
        kwargs["executor"] = workflow.executor
    # The backend must track the managed worker itself, not a shell that can
    # die on cancellation while its child continues publishing checked work.
    return Target(name=intent["submission"], inputs=[], outputs=[], options=dict(options),
                  working_dir=workflow.working_dir, spec="exec " + shlex.join(command), **kwargs)


def _log_aliases(working_dir, public_name, job_name):
    # Keep the scheduler-directory aliases for direct filesystem access.
    # Each workflow resolves CLI log requests from its own submission records.
    for alias_path, job_path in zip(get_log_paths(working_dir, public_name),
                                    get_log_paths(working_dir, job_name)):
        with _files.directory(alias_path.parent, create=True) as logs:
            if os.path.lexists(alias_path):
                os.unlink(alias_path.name, dir_fd=logs)
            os.symlink(os.path.relpath(job_path, alias_path.parent), alias_path.name, dir_fd=logs)
            _files.sync_directory(logs)


def _producer_dependencies(store, attempt, submitted, backend, ctx):
    dependencies = []
    for name in attempt["producers"]:
        completion = submitted[name].get("gwflow_complete")
        if completion is None or completion.submission is None:
            raise WorkflowError(f"Producer {name} has no available Completion submission")
        producer = store.producer_attempt(attempt, name)
        admission.require_inactive_history(store, producer, backend, ctx, before_submit=True)
        active = admission.producer_dependency(store, producer, completion, backend, ctx)
        if active is not None:
            admission.restore_tracking(backend, ctx.backend, {name: active})
            dependencies.append(Target(active.submission, [], [], {}))
    return dependencies


def _require_inactive_roots(store, roots, backend, ctx, consumers):
    for attempt in store.recorded_tasks():
        activity = admission.replacement_activity(store, attempt, backend, ctx, consumers)
        if activity.reason:
            raise WorkflowError(f"Cannot recreate {', '.join(roots)} root: {activity.reason}")


def submit_plan(plan, workflow, ctx, *, dry_run, outcomes, progress):
    if plan.blocked:
        raise WorkflowError("; ".join(f"Task {task.name}: {task.reason}" for task in plan.blocked))
    if dry_run:
        return
    has_pending = any(task.pending for task in plan.tasks)
    if has_pending:
        plan.store.check_scheduler_directory(ctx.working_dir, claim=True)
    with plan.store.preserve_roots():
        _submit_initialized_plan(plan, workflow, ctx, has_pending=has_pending, outcomes=outcomes, progress=progress)


def _submit_initialized_plan(plan, workflow, ctx, *, has_pending, outcomes, progress):
    replacements = [task for task in plan.tasks if task.action in ("fresh", "initialize") and task.attempt is not None]
    transfers = [task for task in plan.tasks if task.action in ("transfer", "repair")]
    finish_without_workspace = {task.name for task in plan.tasks if task.action == "compact"}
    needed_roots = {"results", "staging"} if has_pending else set()
    if any(task.action in ("fresh", "initialize") for task in plan.tasks):
        needed_roots.add("work")
    recreate = sorted(key for key in needed_roots if plan.store.root_needs_recreation(key))
    if replacements or transfers or recreate:
        with report_activity("Waiting for scheduler..."), create_backend(ctx.backend, working_dir=ctx.working_dir, config=ctx.config) as backend:
            producers = None if recreate else [task.attempt for task in [*replacements, *transfers]]
            consumers = admission.consumer_activity(plan.store, backend, ctx, producers=producers)
            for task in [*replacements, *transfers]:
                activity = admission.replacement_activity(plan.store, task.attempt, backend, ctx, consumers)
                if activity.reason:
                    raise WorkflowError(f"Task {task.name}: {activity.reason}")
                if task.action == "transfer":
                    if transfer.inspect(plan.store, task.attempt).action in ("install", "complete"):
                        finish_without_workspace.add(task.name)
                elif task.action == "repair":
                    transfer.inspect_repair(plan.store, task.attempt)
                elif plan.store.result_removal(task.attempt) != task.removal:
                    raise WorkflowError(f"Task {task.name}: results ownership changed after planning")
            if recreate:
                _require_inactive_roots(plan.store, recreate, backend, ctx, consumers)

        def recheck_root(key):
            with _observations.planning_pass(), create_backend(ctx.backend, ctx.working_dir, ctx.config) as backend:
                consumers = admission.consumer_activity(plan.store, backend, ctx)
                _require_inactive_roots(plan.store, [key], backend, ctx, consumers)

        for key in recreate:
            plan.store.recreate_root(key, recheck_root)

    def check_result_removal(attempt):
        # Selection is durable by this point. Take a new scheduler snapshot for
        # this removal, including recorded consumers outside the Execution scope.
        with _observations.planning_pass(), create_backend(ctx.backend, ctx.working_dir, ctx.config) as backend:
            consumers = admission.consumer_activity(plan.store, backend, ctx, producers=[attempt])
            activity = admission.replacement_activity(plan.store, attempt, backend, ctx, consumers)
            if activity.reason:
                raise WorkflowError(f"Task {attempt['task']}: {activity.reason}")

    selected = []
    for task in plan.tasks:
        if task.action in ("fresh", "initialize", "prepare", "continue", "retry", "transfer", "repair", "compact"):
            attempt = task.attempt
            if task.action == "fresh":
                attempt = plan.store.select_fresh_attempt(
                    task, workflow._result_dirs[task.name], tracking=True, managed_tmpdir=workflow.managed_tmpdir,
                    producers={name: plan.store.recorded_current(name)["attempt"] for name in producer_names(task.structure)})
            if task.action in ("fresh", "initialize"):
                attempt = plan.store.finish_initialization(attempt, check_result_removal)
            elif task.action == "repair":
                attempt = plan.store.start_repair(attempt, transfer.inspect_repair(plan.store, attempt).sources)
            selected.append((task, attempt))
        elif task.action == "reuse" and any(item.reconcile for item in task.submissions.values()):
            # A fast completion can finish before its frontend saves the ack.
            # Reconcile it even when no further jobs need submission.
            selected.append((task, task.attempt))
    if not selected:
        return
    submitted = {task.name: dict(task.submissions) for task in plan.tasks}
    with progress, create_backend(ctx.backend, working_dir=ctx.working_dir, config=ctx.config) as backend:
        with get_spec_hashes(working_dir=ctx.working_dir, config=ctx.config) as hashes:
            for task, attempt in selected:
                observed = {} if task.action == "fresh" else dict(task.submissions)
                selected_backend = admission.backend_identity(backend, ctx.backend)
                cross_backend = any(item.intent and item.intent["backend"] != selected_backend
                                    for item in observed.values())
                if task.retry and (task.action != "prepare" or plan.store.exists(attempt, "inputs.json")):
                    plan.store.check_inputs(attempt)
                if task.retry or (cross_backend and task.pending):
                    with _observations.planning_pass(), admission.submission_observer(backend, ctx) as observer:
                        admission.require_inactive_history(plan.store, attempt, observer, ctx)
                        observed = admission.observe_for_plan(plan.store, attempt, observer, ctx, for_submission=True)
                    uncertain = [item.submission for item in observed.values() if item.state == "uncertain"]
                    if uncertain:
                        raise WorkflowError(f"Task {task.name}: unresolved submission prevents retry: " + ", ".join(uncertain))
                    admission.require_compatible_activity(observed, selected_backend["name"])
                else:
                    admission.require_inactive_history(plan.store, attempt, backend, ctx)
                    if task.action in ("repair", "reuse", "compact"):
                        observed = admission.observe(plan.store, attempt, backend, ctx.backend)
                submitted[task.name] = observed
                if task.action == "compact":
                    if any(item.state in ("active", "uncertain") for item in observed.values()):
                        raise WorkflowError(f"Task {task.name}: active or unresolved submission prevents compaction retry")
                    if (plan.store.current(task.name, attempt["result_dir"]) != attempt
                            or not plan.store.completed(attempt)):
                        raise WorkflowError(f"Task {task.name}: Completion changed before compaction retry; run again")
                if task.retry:
                    admission.require_retry_inactive(observed, task.retry)
                    attempt = plan.store.replace_executions(task, tracking=True)
                admission.restore_tracking(backend, ctx.backend, observed)
                for item in observed.values():
                    if item.reconcile:
                        admission.acknowledge(plan.store, attempt, item.intent, item.job_id)
                waiting_for = {name: completion.submission for name in attempt["producers"]
                               if (completion := submitted[name].get("gwflow_complete")) and completion.state == "active"}
                needs_workspace = task.name not in finish_without_workspace

                def check_admission(dependencies):
                    # A new attempt has no older Submissions. Retries and
                    # continuations can acquire one when their intent is published.
                    if task.action not in ("fresh", "initialize"):
                        admission.require_inactive_history(plan.store, attempt, backend, ctx, before_submit=True,
                                                           check_finisher=local != "gwflow_complete")
                    producers = _producer_dependencies(plan.store, attempt, submitted, backend, ctx)
                    if local == "gwflow_prepare" or "gwflow_prepare" not in task.pending:
                        dependencies[:0] = producers
                    plan.store.require_submission_storage(attempt, needs_workspace=needs_workspace)

                for local in task.pending:
                    outcome = outcomes[task.name, local]
                    outcome.attempt = attempt["attempt"]
                    try:
                        plan.store.validate_roots(required=needed_roots)
                        dependencies, references = [], []
                        for previous in admission.predecessors(attempt, local):
                            item = observed[previous]
                            references.append({"local": previous, **admission.identity(item.intent)})
                            if item.state != "complete":
                                if item.job_id is None:
                                    raise WorkflowError(f"Unresolved dependency submission: {item.submission}")
                                dependencies.append(Target(item.submission, [], [], {}))
                        with admission.submission_intent(plan.store, attempt, local, references, backend, ctx.backend,
                                                         outcome, waiting_for_completions=waiting_for) as intent:
                            target = _job(plan.store, attempt, local, workflow, intent)
                            _log_aliases(ctx.working_dir, f"{attempt['task']}__{local}", target.name)
                            observed[local] = admission.submit(plan.store, attempt, intent, target, dependencies,
                                                               backend, hashes, outcome, before_submit=check_admission)
                    except BaseException:
                        outcome.failed = True
                        raise
