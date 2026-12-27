"""Initialize and admit only the jobs selected by a managed lifecycle plan."""

from gwf.core import get_spec_hashes
from gwf.exceptions import WorkflowError

from gwflow.attempts import result_recovery
from gwflow.authoring.dependency_graph import producer_names
from gwflow.backends.factory import create_backend
from gwflow.display.activity import activity as report_activity
from gwflow.inspection import observation_cache
from gwflow.storage import owned_files
from gwflow.submissions import activity_checks, admission, tracking
from gwflow.submissions import observations as job_observations


def _require_inactive_roots(store, roots, backend, ctx, consumers):
    for attempt in store.recorded_tasks():
        activity = activity_checks.replacement_activity(store, attempt, backend, ctx, consumers)
        if activity.reason:
            raise WorkflowError(f"Cannot recreate {', '.join(roots)} root: {activity.reason}")


def submit_plan(plan, workflow, ctx, *, dry_run, strict_admission, outcomes, progress):
    if plan.blocked:
        raise WorkflowError("; ".join(f"Task {task.name}: {task.reason}" for task in plan.blocked))
    if dry_run:
        return
    has_pending = any(task.pending for task in plan.tasks)
    if has_pending:
        plan.store.check_scheduler_directory(ctx.working_dir, claim=True)
    with plan.store.preserve_roots(), owned_files.submission_directories(plan.store.locations["book"]):
        needed_roots, finish_without_workspace = _recheck_storage(plan, ctx, has_pending)
        selected = _select_attempts(plan, workflow, ctx)
        if selected:
            _dispatch(plan, workflow, ctx, selected, needed_roots, finish_without_workspace, outcomes, progress,
                      strict_admission=strict_admission)


def _recheck_storage(plan, ctx, has_pending):
    replacements = [task for task in plan.tasks if task.action in ("fresh", "initialize") and task.attempt is not None]
    transfers = [task for task in plan.tasks if task.action in ("transfer", "repair")]
    finish_without_workspace = {task.name for task in plan.tasks if task.action == "compact"}
    needed_roots = {"results", "staging"} if has_pending else set()
    if any(task.action in ("fresh", "initialize") for task in plan.tasks):
        needed_roots.add("work")
    recreate = sorted(key for key in needed_roots if plan.store.root_needs_recreation(key))
    changing = [*replacements, *transfers]
    if changing or recreate:
        with report_activity("Waiting for scheduler..."), create_backend(ctx.backend, ctx.working_dir, ctx.config) as backend:
            _check_replacements(plan.store, changing, recreate, finish_without_workspace, backend, ctx)

        def recheck_root(key):
            with observation_cache.planning_pass(), create_backend(ctx.backend, ctx.working_dir, ctx.config) as backend:
                consumers = activity_checks.consumer_activity(plan.store, backend, ctx)
                _require_inactive_roots(plan.store, [key], backend, ctx, consumers)

        for key in recreate:
            plan.store.recreate_root(key, recheck_root)

    return needed_roots, finish_without_workspace


def _check_replacements(store, changing, recreate, finish_without_workspace, backend, ctx):
    producers = None if recreate else [task.attempt for task in changing]
    consumers = activity_checks.consumer_activity(store, backend, ctx, producers=producers)
    for task in changing:
        activity = activity_checks.replacement_activity(store, task.attempt, backend, ctx, consumers)
        if activity.reason:
            raise WorkflowError(f"Task {task.name}: {activity.reason}")
        if task.action == "transfer":
            if result_recovery.inspect(store, task.attempt).action in ("install", "complete"):
                finish_without_workspace.add(task.name)
        elif task.action == "repair":
            result_recovery.inspect_repair(store, task.attempt)
        elif store.result_removal(task.attempt) != task.removal:
            raise WorkflowError(f"Task {task.name}: results ownership changed after planning")
    if recreate:
        _require_inactive_roots(store, recreate, backend, ctx, consumers)


def _select_attempts(plan, workflow, ctx):
    def check_result_removal(attempt):
        # Selection is durable by this point. Take a new scheduler snapshot for
        # this removal, including recorded consumers outside the Execution scope.
        with observation_cache.planning_pass(), create_backend(ctx.backend, ctx.working_dir, ctx.config) as backend:
            consumers = activity_checks.consumer_activity(plan.store, backend, ctx, producers=[attempt])
            activity = activity_checks.replacement_activity(plan.store, attempt, backend, ctx, consumers)
            if activity.reason:
                raise WorkflowError(f"Task {attempt['task']}: {activity.reason}")

    # The submission guard serializes selections. Check the whole layout
    # once for new and resumed initializations, including omitted owners.
    # Replacements also recheck individually at the point of mutation.
    check_batch = any(task.action == "initialize" or (task.action == "fresh" and task.attempt is None)
                      for task in plan.tasks)
    if check_batch:
        plan.store.validate_result_ownership(workflow._result_dirs)

    selected = []
    for task in plan.tasks:
        if task.action in ("fresh", "initialize", "prepare", "continue", "retry", "transfer", "repair", "compact"):
            attempt = task.attempt
            if task.action == "fresh":
                attempt = plan.store.select_fresh_attempt(
                    task, workflow._result_dirs.get(task.name), tracking=True, managed_tmpdir=workflow.managed_tmpdir,
                    producers={name: plan.store.recorded_current(name)["attempt"] for name in producer_names(task.structure)})
            if task.action in ("fresh", "initialize"):
                attempt = plan.store.finish_initialization(attempt, check_result_removal)
            elif task.action == "repair":
                attempt = plan.store.start_repair(attempt, result_recovery.inspect_repair(plan.store, attempt).sources)
            selected.append((task, attempt))
        elif task.action == "reuse" and any(item.reconcile for item in task.submissions.values()):
            # A fast completion can finish before its frontend saves the ack.
            # Reconcile it even when no further jobs need submission.
            selected.append((task, task.attempt))
    if check_batch:
        # Check the durable selections before admitting any jobs.
        plan.store.validate_result_ownership(workflow._result_dirs)
    return selected


def _refresh_submissions(store, task, attempt, backend, ctx):
    observed = {} if task.action == "fresh" else dict(task.submissions)
    selected_backend = job_observations.backend_identity(backend, ctx.backend)
    cross_backend = any(item.intent and item.intent["backend"] != selected_backend
                        for item in observed.values())
    if task.retry and (task.action != "prepare" or store.exists(attempt, "inputs.json")):
        store.check_inputs(attempt)
    if task.retry or (cross_backend and task.pending):
        with observation_cache.planning_pass(), job_observations.submission_observer(backend, ctx) as observer:
            activity_checks.require_inactive_history(store, attempt, observer, ctx)
            observed = job_observations.observe_for_plan(store, attempt, observer, ctx, for_submission=True)
            if task.retry:
                consumers = activity_checks.consumer_activity(store, observer, ctx, producers=[attempt])
                conflict = activity_checks.retry_activity(attempt, consumers)
                if conflict.reason:
                    raise WorkflowError(f"Task {task.name}: {conflict.reason}")
        uncertain = [item.submission for item in observed.values() if item.state == "uncertain"]
        if uncertain:
            raise WorkflowError(f"Task {task.name}: unresolved submission prevents retry: " + ", ".join(uncertain))
        activity_checks.require_compatible_activity(observed, selected_backend["name"])
    else:
        activity_checks.require_inactive_history(store, attempt, backend, ctx)
        if task.action in ("repair", "reuse", "compact"):
            observed = job_observations.observe(store, attempt, backend, ctx.backend)
    return observed


def _reconcile(store, task, attempt, observed, backend, ctx):
    if task.action == "compact":
        if any(item.state in ("active", "uncertain") for item in observed.values()):
            raise WorkflowError(f"Task {task.name}: active or unresolved submission prevents compaction retry")
        if (store.current(task.name, attempt["result_dir"]) != attempt
                or not store.completed(attempt)):
            raise WorkflowError(f"Task {task.name}: Completion changed before compaction retry; run again")
    if task.retry:
        activity_checks.require_retry_inactive(observed, task.retry)
        attempt = store.replace_executions(task, tracking=True)
    tracking.restore_tracking(backend, ctx.backend, observed)
    for item in observed.values():
        if item.reconcile:
            admission.acknowledge(store, attempt, item.intent, item.job_id)
    return attempt


def _dispatch(plan, workflow, ctx, selected, needed_roots, finish_without_workspace, outcomes, progress, *,
              strict_admission):
    submitted = {task.name: dict(task.submissions) for task in plan.tasks}
    with progress, create_backend(ctx.backend, working_dir=ctx.working_dir, config=ctx.config) as backend:
        with get_spec_hashes(working_dir=ctx.working_dir, config=ctx.config) as hashes:
            session = admission.Admission(plan.store, workflow, ctx, backend, hashes, submitted,
                                          needed_roots, finish_without_workspace, strict_admission)
            for task, attempt in selected:
                observed = _refresh_submissions(plan.store, task, attempt, backend, ctx)
                attempt = _reconcile(plan.store, task, attempt, observed, backend, ctx)
                submitted[task.name] = observed
                session.admit_task(task, attempt, outcomes)
