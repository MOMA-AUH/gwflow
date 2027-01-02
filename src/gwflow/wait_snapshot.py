"""Inspect one waiting scope in a disposable process."""

import json
from pathlib import Path

import click
from gwf.core import pass_context
from gwf.exceptions import WorkflowError

from gwflow.cli.options import command_hints
from gwflow.cli.workflow_loading import load_workflow
from gwflow.display.activity import observe_activity
from gwflow.planning.inspection import plan_workflow
from gwflow.planning.next_action import definition_change, input_metadata_changes
from gwflow.reports.task_status import task_row
from gwflow.storage.submission_lock import submission_guard
from gwflow.submissions.observations import waiting_observations


@click.command(name='wait-snapshot')
@click.option('--snapshot-file', 'destination', type=click.Path(path_type=Path), required=True)
@click.argument('selectors', nargs=-1)
@pass_context
def capture(ctx, destination, selectors):
    previous_phase = None

    def publish_activity(state):
        nonlocal previous_phase
        if state is not None and state['phase'] != previous_phase:
            previous_phase = state['phase']
            path = destination.with_suffix('.phase')
            temporary = path.with_suffix('.tmp')
            temporary.write_text(state['phase'])
            temporary.replace(path)

    with observe_activity(publish_activity, display=False):
        capture_snapshot(ctx, destination, selectors)


def capture_snapshot(ctx, destination, selectors):
    request_path = destination.parent / "request.json"
    awaited = json.loads(request_path.read_text()) if request_path.exists() else None
    workflow = load_workflow(ctx, cache_parent=destination.parent)
    if awaited is not None:
        missing = set(awaited) - workflow._tasks.keys()
        if missing:
            raise WorkflowError("Awaited Tasks removed: " + ", ".join(sorted(missing)))
        selectors = tuple(awaited)
    with submission_guard(ctx.working_dir, workflow.working_dir), waiting_observations() as scheduler_errors:
        plan = plan_workflow(workflow, ctx, selectors=selectors, command="wait")
        observations = {task.name: task for task in plan.tasks}
        hints = command_hints()
        tasks = []
        for task in plan.tasks:
            if awaited is not None:
                if task.name not in awaited:
                    continue
                if task.attempt is None or task.attempt["attempt"] != awaited[task.name]:
                    raise WorkflowError(f"Awaited Task attempt replaced: {task.name}")
            validate_attempt(plan.store, task, observations)
            tasks.append(observe_task(task, hints))
    destination.write_text(json.dumps({'tasks': tasks, 'scheduler_errors': sorted(set(scheduler_errors)),
                                      'inspection_options': ctx.inspection_options()}))


def validate_attempt(store, task, observations):
    """Uncertainty must not hide a decisive invalidation of the awaited work."""
    if task.attempt is None or not task.observations_available:
        # Report the planner's inspection error when it could not observe the attempt.
        return
    conflicts = [local for local, item in task.submissions.items() if item.identity_conflict]
    conflicts.extend(item.submission for item in task.superseded_submissions if item.identity_conflict)
    if conflicts:
        raise WorkflowError(f"Conflicting saved and tracked job IDs for {task.name}: " + ', '.join(conflicts))
    initializing = store.read(task.attempt, 'ready.json', 'ready') is None
    change = definition_change(store, task, observations, force_option=None, initializing=initializing)
    if change:
        raise WorkflowError(f"Awaited Task {task.name} invalidated: {change[1]}")
    if task.action != 'deferred' and (changes := input_metadata_changes(store, task)):
        raise WorkflowError(f"Awaited Task {task.name} invalidated: input metadata changed: " + '; '.join(changes))


def observe_task(task, hints):
    failures = [local for local, item in task.submissions.items() if item.state in ('failed', 'cancelled')]
    unknown = any(item.state == 'uncertain' for item in task.submissions.values())
    missing = [local for local, item in task.submissions.items() if item.state == 'pending']
    reason = task.reason
    if missing:
        reason = 'Jobs require submission: ' + ', '.join(missing) + '; ' + reason
    if failures:
        reason = 'Jobs failed or canceled: ' + ', '.join(failures) + '; ' + reason
    waiting_on_jobs = (task.action == 'active' or
                       task.reason_code in ('submission_unresolved', 'activity_conflict')
                       and (unknown or bool(task.superseded_submissions)))
    row = task_row(task, hints)
    targets = row.target_progress
    return {'name': task.name, 'attempt': task.attempt['attempt'] if task.attempt else None,
            'state': row.state, 'reason': reason,
            'completed': targets.completed, 'total': targets.total, 'detail': row.detail,
            'routine': task.action in ('active', 'reuse') and not failures and not missing and row.completed is not None,
            'complete': task.action == 'reuse' and not failures,
            'pending': not failures and not missing and waiting_on_jobs}


if __name__ == "__main__":
    from gwflow.cli import inspection_main

    inspection_main(capture)
