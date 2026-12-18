"""Preview or delete owned work under the shared frontend guard."""

import click
from gwf.core import pass_context
from gwf.exceptions import WorkflowError

from gwflow.attempts.store import Store
from gwflow.backends.factory import create_backend
from gwflow.cli.workflow_loading import load_workflow
from gwflow.display.activity import activity
from gwflow.execution import cleanup_eligibility, output_eligibility, remove_outputs, work_cleanup
from gwflow.inspection import observation_cache
from gwflow.reports.operation_receipts import OperationReceipts
from gwflow.storage.submission_lock import submission_guard


@click.command("clean")
@click.argument("selectors", nargs=-1)
@click.option("--delete", is_flag=True, help="Delete eligible work and internal outputs without prompting.")
@click.option("--attempt", "attempt_ids", multiple=True, help="Select exact recorded inactive attempts, giving up retry progress and repair sources.")
@click.option("--plain", is_flag=True, help="Use undecorated output.")
@pass_context
def clean_work(ctx, selectors, delete, attempt_ids, plain):
    """Preview cleanup for Task names or quoted globs. Omit selectors for all Tasks.

    Selecting a composite includes its subtree. Preview lists each child-owned
    output under its Task and attempt. --attempt selects work and staging only.
    --delete also removes eligible internal outputs after all readers finish.
    Public results and logs stay.
    """
    if selectors and attempt_ids:
        raise WorkflowError("Cannot combine Task selectors and --attempt")
    workflow = load_workflow(ctx)
    with submission_guard(ctx.working_dir, workflow.working_dir):
        store = Store.for_workflow(workflow)
        inventory = cleanup_eligibility.CleanupInventory.for_workflow(workflow, store)
        selected_names, selected = inventory.select(selectors, attempt_ids)
        observations = [cleanup_eligibility.CleanupObservation(attempt, "unassessed", "inspection did not complete",
                                                   explicit=bool(attempt_ids)) for attempt in selected]
        interrupted = False
        try:
            with (activity("Waiting for scheduler..."), observation_cache.planning_pass(),
                  create_backend(ctx.backend, working_dir=ctx.working_dir, config=ctx.config) as backend):
                for index, attempt in enumerate(selected):
                    observations[index] = cleanup_eligibility.observe(store, attempt, backend, ctx, explicit=bool(attempt_ids))
                if not attempt_ids:
                    output_eligibility.preview(store, inventory, observations, backend, ctx)
            if delete and any(item.action == "blocked" for item in observations):
                raise WorkflowError("Cleanup refused for ownership or activity")
            if delete and any(output.action == "uncertain" and not output.resume
                              for item in observations for output in item.outputs):
                raise WorkflowError("Cleanup refused for unresolved output cleanup")
            if delete:
                with activity("Rechecking scheduler before deletion..."):
                    for item in observations:
                        for output in item.outputs:
                            if output.action == "eligible" or output.resume:
                                remove_outputs.remove(store, workflow, item.attempt, output, ctx)
                    for item in observations:
                        if item.action == "eligible":
                            work_cleanup.remove(store, item, ctx)
            if delete and any(item.action == "blocked" for item in observations):
                raise WorkflowError("Cleanup refused after rechecking ownership or activity")
        except BaseException:
            interrupted = True
            raise
        finally:
            if delete and interrupted:
                for item in observations:
                    if item.action == "eligible":
                        item.action, item.reason = "not_processed", "eligible work was not processed"
                    for output in item.outputs:
                        if output.action == "eligible":
                            output.action, output.reason = "not_processed", "eligible output was not processed"
            OperationReceipts(store, plain=plain).cleanup(observations, selected_names, delete=delete, interrupted=interrupted)
