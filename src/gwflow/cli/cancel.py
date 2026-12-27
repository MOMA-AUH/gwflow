"""Request cancellation of selected current work without changing its lifecycle."""

from contextlib import nullcontext
from dataclasses import dataclass

import click
from gwf.backends import BackendStatus
from gwf.core import pass_context

from gwflow.attempts.store import Store
from gwflow.authoring.names import public_job_name
from gwflow.backends.factory import create_backend
from gwflow.backends.slurm_observations import is_slurm_job_id
from gwflow.cli.options import output_options
from gwflow.cli.workflow_loading import load_workflow
from gwflow.display.activity import activity
from gwflow.display.diagnostics import report_error
from gwflow.inspection import observation_cache
from gwflow.planning.selection import TaskMatches, task_selection
from gwflow.reports.operation_receipts import OperationReceipts
from gwflow.storage.submission_lock import submission_guard
from gwflow.submissions import cancellation
from gwflow.submissions import observations as job_observations


@dataclass
class CancellationOutcome:
    local: str
    state: str
    observation: job_observations.JobObservation | None = None
    reason: str = ""

    @property
    def recorded_cancellation(self):
        receipt = self.observation.slurm_failure_receipt if self.observation is not None else None
        return receipt if receipt and receipt["state"] == "cancelled" else None

    @property
    def recorded_cancellation_job_id(self):
        receipt = self.recorded_cancellation
        job_id = receipt.get("job_id") if receipt else None
        return job_id if is_slurm_job_id(job_id) else None

    @property
    def failed(self):
        return self.state in ("foreign_active", "unresolved", "failed")

    @property
    def diagnostic(self):
        return (self.failed or self.state == "unconfirmed" or
                (self.observation is not None and self.state != "not_admitted" and
                 self.observation.backend_state == BackendStatus.UNKNOWN))


@output_options
@click.command()
@click.argument("selectors", nargs=-1, required=True)
@click.option("--dry-run", is_flag=True, help="Preview cancellation requests without sending them.")
@pass_context
def cancel(ctx, selectors, dry_run, details, plain):
    """Request cancellation for explicit Task names or quoted Task-name globs.

    Use '*' to select all declared and recorded Tasks. Only their current
    attempts are addressed; dependent-job handling belongs to the backend.
    Without --dry-run, requests are sent without a confirmation prompt.
    Requests return without waiting for jobs to stop. A later ordinary run
    can retry eligible work once existing inactivity checks permit it.

    Outcomes are grouped by Task. --details includes every per-job receipt
    and full available identities from this invocation. Failures and uncertain
    observations retain their diagnostic identities in the default report.
    """
    workflow = load_workflow(ctx)
    errors = 0
    try:
        with submission_guard(ctx.working_dir, workflow.working_dir):
            store = Store.for_workflow(workflow)
            # An abandoned initialization alone cannot satisfy a selector.
            # Filter recorded names first, then validate against actual Tasks.
            recorded = TaskMatches(store.recorded_task_names(), selectors).selected
            attempts = {name: store.recorded_current(name) for name in sorted(recorded)
                        if not store.unselected_initialization(name)}
            selected = task_selection(workflow._tasks.keys() | attempts.keys(), selectors)
            connection = (create_backend(ctx.backend, working_dir=ctx.working_dir, config=ctx.config)
                          if attempts else nullcontext())
            outcomes_by_task: dict[str, list[CancellationOutcome]] = {}
            totals = {}
            interrupted = False
            try:
                with activity("Waiting for scheduler..."), connection as backend, observation_cache.observation():
                    for name in sorted(selected):
                        attempt = attempts.get(name)
                        outcomes = outcomes_by_task[name] = []
                        if attempt is not None:
                            candidates = cancellation.cancellation_admissions(store, attempt)
                            totals[name] = len(candidates)
                            outcomes.extend(cancel_jobs(store, attempt, candidates, backend, ctx, dry_run))
                        errors += sum(item.failed for item in outcomes)
            except BaseException:
                interrupted = True
                raise
            finally:
                report = OperationReceipts(store, plain=plain)
                for name, outcomes in outcomes_by_task.items():
                    attempt = attempts.get(name)
                    removed = "; no longer declared" if name not in workflow._tasks else ""
                    report.cancellations(name, attempt, outcomes, removed=removed,
                                         details=details or interrupted,
                                         total=totals.get(name),
                                         interrupted=interrupted and attempt is not None)
    except OSError as error:
        raise click.ClickException(str(error)) from error
    if errors:
        raise click.ClickException(f"Cancellation incomplete: {errors} job{'s' if errors != 1 else ''} could not be addressed.")


def cancel_jobs(store, attempt, candidates, backend, ctx, dry_run):
    """Yield each observed or requested outcome without changing Task records."""
    name = attempt["task"]
    foreign_slurm = cancellation.prepare_cancellation_observations(store, attempt, candidates, backend, ctx)
    for candidate in candidates:
        local = candidate.local
        try:
            item = cancellation.observe_cancellation(store, attempt, candidate, backend, ctx.backend, foreign_slurm)
        except Exception as error:
            report_error(error, f"Observing {public_job_name(name, local)}")
            yield CancellationOutcome(local, "unresolved",
                                      cancellation.cancellation_diagnostic_identity(store, attempt, candidate), str(error))
            continue
        if item.state == "active" and item.intent["backend"] != job_observations.backend_identity(backend, ctx.backend):
            yield CancellationOutcome(local, "foreign_active", item)
            continue
        if item.state in ("complete", "failed", "cancelled", "pending"):
            if item.backend_state in (BackendStatus.COMPLETED, BackendStatus.FAILED, BackendStatus.CANCELLED):
                state = "inactive"
            elif item.state == "complete":
                state = "recorded_success"
            elif item.state == "failed":
                state = "recorded_failure"
            elif item.state == "cancelled":
                state = "recorded_cancellation"
            else:
                state = "not_admitted"
            yield CancellationOutcome(local, state, item)
            continue
        try:
            cancellation.require_cancellation_identity(backend, ctx.backend, item)
        except Exception as error:
            report_error(error, f"Identifying {public_job_name(name, local)}")
            yield CancellationOutcome(local, "unresolved", item, str(error))
            continue
        if dry_run:
            yield CancellationOutcome(local, "preview", item)
            continue
        outcome = CancellationOutcome(local, "unconfirmed", item)
        yield outcome
        try:
            cancellation.request_cancellation(backend, ctx.backend, item)
        except Exception as error:
            report_error(error, f"Canceling {public_job_name(name, local)}")
            outcome.state, outcome.reason = "failed", str(error)
        else:
            outcome.state = "requested"
