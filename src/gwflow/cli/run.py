"""The controlled persistence and submission boundary for managed workflows."""

import click
from gwf.core import pass_context

from gwflow.cli.options import command_hints, output_options
from gwflow.cli.workflow_loading import load_workflow
from gwflow.execution.dispatch import submit_plan
from gwflow.planning.inspection import plan_workflow
from gwflow.reports.operation_receipts import OperationReceipts
from gwflow.reports.static_status import Report
from gwflow.reports.task_status import selected_rows
from gwflow.storage.submission_lock import submission_guard
from gwflow.submissions.admission import SubmissionOutcome


@output_options
@click.command()
@click.argument("selectors", nargs=-1)
@click.option("-d", "--dry-run", is_flag=True, help="Preview the execution plan without submitting jobs.")
@click.option("-f", "--force", is_flag=True, help="Start fresh attempts for directly selected Tasks.")
@pass_context
def run(ctx, selectors, dry_run, force, details, plain):
    """Run Task names or quoted globs with their required upstream Tasks.

    Show the execution plan, confirmed submission progress, and final outcome.
    Counts describe new backend acceptances, not completed jobs. --details
    includes every per-job receipt; failures keep diagnostic identities visible
    in the default report.
    """
    workflow = load_workflow(ctx)
    with submission_guard(ctx.working_dir, workflow.working_dir):
        plan = plan_workflow(workflow, ctx, selectors=selectors, force=force, command="run")
        hints = command_hints()
        report = Report(plan.store, plain=plain, hints=hints)
        report.plan(plan, selected_rows(workflow, plan, hints=hints), scheduler_dir=ctx.working_dir,
                    expand=details, preview=dry_run)
        receipts = OperationReceipts(plan.store, plain=plain, hints=hints)
        outcomes = {(task.name, local): SubmissionOutcome(task.name, local)
                    for task in plan.tasks for local in task.pending}
        try:
            submit_plan(plan, workflow, ctx, dry_run=dry_run, outcomes=outcomes,
                        progress=report.submission_progress(outcomes.values()))
        except BaseException:
            if not dry_run and not plan.blocked:
                receipts.submissions(outcomes.values(), interrupted=True, details=details)
            raise
        if not dry_run:
            receipts.submissions(outcomes.values(), details=details)
