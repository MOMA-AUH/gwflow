"""The controlled persistence and submission boundary for managed workflows."""

import click
from gwf.core import pass_context

from gwflow.storage.submission_lock import submission_guard as _submission_guard
from ._frontend import load_workflow
from gwflow.submissions.admission import SubmissionOutcome
from gwflow.planning.inspection import plan_workflow
from .presentation import Report, output_options, selected_rows
from gwflow.execution.dispatch import submit_plan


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
    with _submission_guard(ctx.working_dir, workflow.working_dir):
        plan = plan_workflow(workflow, ctx, selectors=selectors, force=force, command="run")
        report = Report(plan.store, plain=plain)
        report.plan(plan, selected_rows(workflow, plan), scheduler_dir=ctx.working_dir,
                    expand=details, preview=dry_run)
        outcomes = {(task.name, local): SubmissionOutcome(task.name, local)
                    for task in plan.tasks for local in task.pending}
        try:
            submit_plan(plan, workflow, ctx, dry_run=dry_run, outcomes=outcomes,
                        progress=report.submission_progress(outcomes.values()))
        except BaseException:
            if not dry_run and not plan.blocked:
                report.submissions(outcomes.values(), interrupted=True, details=details)
            raise
        if not dry_run:
            report.submissions(outcomes.values(), details=details)
