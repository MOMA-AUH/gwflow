"""Inspect a workflow in one observation pass without allocating attempts."""

from contextlib import ExitStack
from typing import Literal

from gwf.exceptions import WorkflowError

from gwflow.display.activity import activity as report_activity
from gwflow.inputs import image_cache
from gwflow.inspection import observation_cache
from gwflow.inspection.errors import InspectionBlocker, ResultOwnershipConflict
from gwflow.planning.execution_scope import execution_scope
from gwflow.planning.next_action import check_cleaned_inputs, choose_action
from gwflow.planning.plan import Plan, TaskObservation
from gwflow.submissions import activity_checks
from gwflow.submissions import observations as job_observations


@observation_cache.planning_pass()
@report_activity("Preparing Task inspection...")
def plan_workflow(workflow, ctx, *, selectors=(), force=False, command: Literal["status", "run", "wait"] = "status"):
    # Wait reports worker failure immediately. Status and run both need the
    # admitting scheduler's evidence before offering retry.
    check_retry_eligibility = command != "wait"
    store, selected, scope = execution_scope(workflow, ctx, selectors, command, force=force)
    observations = {}
    with ExitStack() as resources:
        with report_activity("Waiting for scheduler..."):
            backend = resources.enter_context(job_observations.observation_backend(
                ctx.backend, working_dir=ctx.working_dir, config=ctx.config))
        with report_activity("Inspecting Tasks...", total=len(scope)) as inspected:
            for name, declaration in scope.items():
                observations[name] = _inspect_task(
                    workflow, name, declaration, store, backend, ctx, observations,
                    force=force and name in selected, check_retry_eligibility=check_retry_eligibility)
                inspected(len(observations))
        tasks = list(observations.values())
        with report_activity("Checking Task dependencies..."):
            _check_consumers(store, workflow, tasks, backend, ctx)
    return Plan(store, tasks)


def _inspect_task(workflow, name, declaration, store, backend, ctx, observations, *, force, check_retry_eligibility):
    structure, commands = declaration
    try:
        attempt = store.current(name, workflow._result_dirs.get(name))
    except WorkflowError:
        # An omitted owner can explain an otherwise unowned destination.
        try:
            store.validate_result_ownership(workflow._result_dirs)
        except ResultOwnershipConflict:
            raise
        except WorkflowError:
            # Uncertain ownership cannot replace the original evidence failure.
            pass
        raise
    observation = TaskObservation(name, "fresh", "no completed managed attempt", structure, commands, attempt)
    try:
        image_cache.resolve(workflow._task_at(name), structure, store.locations)
    except WorkflowError as error:
        observation.action, observation.reason = "blocked", str(error)
        observation.reason_code = "image_unavailable"
        return observation
    try:
        choose_action(store, observation, observations, backend, ctx, force=force,
                      check_retry_eligibility=check_retry_eligibility)
        check_cleaned_inputs(store, observation, observations)
    except (WorkflowError, OSError) as error:
        observation.action, observation.reason = "blocked", str(error)
        observation.pending = []
        observation.reason_code = error.code if isinstance(error, InspectionBlocker) else "validation_failed"
    return observation


def _check_consumers(store, workflow, tasks, backend, ctx):
    """Include recorded consumers outside the requested Execution scope."""
    recorded = store.recorded_tasks()
    store.validate_result_ownership(workflow._result_dirs, attempts=recorded)
    changing = [task for task in tasks if task.attempt is not None
                and (task.retry or task.action in ("fresh", "initialize", "transfer", "repair"))]
    consumers = activity_checks.consumer_activity(store, backend, ctx, producers=[task.attempt for task in changing],
                                                  attempts=recorded)
    for task in changing:
        if task.retry:
            activity = activity_checks.retry_activity(task.attempt, consumers)
        else:
            activity = activity_checks.replacement_activity(store, task.attempt, backend, ctx, consumers)
        task.replacement_submissions = activity.submissions
        task.consumers = activity.consumers
        if activity.reason:
            task.action, task.reason = "blocked", activity.reason
            task.reason_code = activity.reason_code
            task.pending = []
