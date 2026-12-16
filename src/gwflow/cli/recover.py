"""Record an operator's whole-Task inactivity assertion without submitting work."""

from contextlib import ExitStack

import click
from gwf.core import pass_context
from gwf.exceptions import WorkflowError

from gwflow.attempts.store import Store
from gwflow.backends.factory import create_backend
from gwflow.backends.observation_deadline import observation_deadline
from gwflow.cli.options import command_hints
from gwflow.cli.workflow_loading import load_workflow
from gwflow.display.activity import activity
from gwflow.display.diagnostics import report_error
from gwflow.reports.operation_receipts import OperationReceipts
from gwflow.storage.submission_lock import submission_guard
from gwflow.submissions import recovery


@click.command()
@click.argument("task")
@pass_context
def recover(ctx, task):
    """Resolve uncertain submissions in TASK's current attempt.

    Invoking this command asserts that the whole Task is inactive. Investigate
    its computation, preparation, and completion jobs first: cancellation alone
    does not prove they have stopped. Known queued or running jobs prevent
    recovery. No jobs are submitted or canceled and no success is inferred.
    The report keeps the resolved count, current-attempt identity, and exact
    submission receipts from this invocation.
    """
    workflow = load_workflow(ctx)
    with submission_guard(ctx.working_dir, workflow.working_dir):
        store = Store.for_workflow(workflow)
        attempts = {attempt["task"]: attempt for attempt in store.recorded_tasks()}
        if task not in set(workflow._task_declarations) | set(attempts):
            raise WorkflowError(f"Unknown Task {task!r}; recover requires one exact Task name")
        attempt = attempts.get(task)
        report = OperationReceipts(store, hints=command_hints())
        declared = task in workflow._task_declarations
        if attempt is None:
            report.recovery(task, attempt, [], declared=declared)
            return
        unavailable = None
        outcomes = []
        interrupted = False
        try:
            with activity("Waiting for scheduler..."), ExitStack() as resources:
                try:
                    with observation_deadline():
                        backend = resources.enter_context(create_backend(ctx.backend, working_dir=ctx.working_dir, config=ctx.config))
                except Exception as error:
                    report_error(error, f"Observing Task {task}")
                    unavailable = str(error)
                    backend = None
                outcomes.extend(recovery.resolve_submissions(store, attempt, backend, ctx))
        except BaseException:
            interrupted = True
            raise
        finally:
            report.recovery(task, attempt, outcomes, declared=declared, unavailable=unavailable, interrupted=interrupted)
