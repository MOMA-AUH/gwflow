"""The controlled persistence and submission boundary for managed workflows."""

import click
from gwf.core import pass_context

from gwflow.authoring.dependency_graph import is_composite, producer_names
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
@click.option("-f", "--force", is_flag=True, help="Start fresh attempts for selected Tasks and all their children.")
@click.option("--strict-admission", is_flag=True,
              help="Recheck Slurm producers before each consumer job to catch failures sooner. "
                   "By default fresh jobs trust IDs acknowledged in this run. "
                   "Failures may surface later and leave dependent jobs pending.")
@pass_context
def run(ctx, selectors, dry_run, force, strict_admission, details, plain):
    """Run Task names or quoted globs with their required upstream Tasks.

    Show the execution plan, confirmed submission progress, and final outcome.
    Counts describe new backend acceptances, not completed jobs. --details
    includes every per-job receipt; failures keep diagnostic identities visible
    in the default report.
    """
    workflow = load_workflow(ctx)
    with submission_guard(ctx.working_dir, workflow.working_dir):
        plan = plan_workflow(workflow, ctx, selectors=selectors, force=force, command="run")
        if dry_run and any(is_composite(task.structure) for task in plan.tasks):
            _preview_composition(workflow, plan.tasks)
        hints = command_hints()
        report = Report(plan.store, plain=plain, hints=hints)
        report.plan(plan, selected_rows(workflow, plan, hints=hints), scheduler_dir=ctx.working_dir,
                    expand=details, preview=dry_run)
        receipts = OperationReceipts(plan.store, plain=plain, hints=hints)
        outcomes = {(task.name, local): SubmissionOutcome(task.name, local)
                    for task in plan.tasks for local in task.pending}
        try:
            submit_plan(plan, workflow, ctx, dry_run=dry_run, strict_admission=strict_admission, outcomes=outcomes,
                        progress=report.submission_progress(outcomes.values()))
        except BaseException:
            if not dry_run and not plan.blocked:
                receipts.submissions(outcomes.values(), interrupted=True, details=details)
            raise
        if not dry_run:
            receipts.submissions(outcomes.values(), details=details)


def _preview_composition(workflow, tasks):
    lines = ["Composite Task dependency preview"]
    for task in tasks:
        name, structure = task.name, task.structure
        if is_composite(structure):
            outputs = {key: f"{source['task']}.{source['output']}"
                       for key, source in structure["retained"].items()}
        else:
            destination = workflow._result_dirs[name]
            outputs = {key: f"{destination}/{source['path']}" for key, source in structure["retained"].items()}
        producers = producer_names(structure, include_exposed=False)
        dependencies = " depends on " + ", ".join(producers) if producers else ""
        lines.append(f"Task {name}{dependencies}")
        for output, location in sorted(outputs.items()):
            lines.append(f"  {name}.{output} <- {location}")
    click.echo("\n".join(lines))
