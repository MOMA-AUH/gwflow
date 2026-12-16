"""Record operator assertions for unresolved submissions."""

import time
from dataclasses import dataclass
from uuid import uuid4

from gwf.backends import BackendStatus
from gwf.exceptions import WorkflowError

from gwflow.attempts.submission_records import identity, read_intent, read_recovery, recovery_path
from gwflow.authoring.workflow import lifecycle_jobs
from gwflow.display.diagnostics import report_error
from gwflow.inspection import observation_cache
from gwflow.submissions.activity_checks import replacement_attempts, replacement_observations
from gwflow.submissions.observations import (
    mark_unresolved_slurm_failures,
    observe_admitting_slurm,
    observe_submissions,
)


@dataclass
class RecoveryOutcome:
    """Invocation receipt retained before a resolution write can fail."""

    submission: str
    confirmed: bool = False


def resolve_submissions(store, attempt, backend, ctx):
    unresolved = []
    for source in replacement_attempts(store, attempt):
        # An inactivity assertion cannot repair a missing current intent.
        for local in lifecycle_jobs(source["executions"]):
            read_intent(store, source, local)
        source_id = source["attempt"] if source["attempt"] != attempt["attempt"] else None
        if source_id is None:
            observations = observe_submissions(store, source, backend, ctx.backend, for_recovery=True)
            with observation_cache.observation():
                active_names, _ = observe_admitting_slurm(store, source, observations, backend, ctx, historical=True)
                mark_unresolved_slurm_failures(store, source, observations)
        else:
            observations, ops, error = replacement_observations(store, source, backend, ctx, for_recovery=True)
            if error is not None:
                report_error(error, "Observing the admitting Slurm backend")
            active_names = ops.active_queue_names if ops is not None else set()
        active = [item.submission for item in observations
                  if item.backend_state in (BackendStatus.SUBMITTED, BackendStatus.RUNNING)
                  or (item.intent and item.intent["backend"] == {"name": "slurm"} and item.submission in active_names)]
        if active:
            raise WorkflowError("Recovery requires whole-Task inactivity; queued or running submissions: " + ", ".join(active))
        for item in observations:
            if item.state != "uncertain":
                continue
            if source_id is None or read_recovery(store, attempt, item.intent, source_attempt=source_id) is None:
                unresolved.append((source_id, item))
    recovery, asserted_at = uuid4().hex, time.time_ns()
    for source_id, item in unresolved:
        source_identity = {} if source_id is None else {"source_attempt": source_id}
        outcome = RecoveryOutcome(item.submission)
        yield outcome
        store.publish(attempt, recovery_path(item.intent, source_id), "operator-recovery",
                      **identity(item.intent), **source_identity, recovery=recovery, asserted_at_ns=asserted_at,
                      assertion="whole-task-inactive", observed_job_id=item.job_id,
                      observed_backend_state=item.backend_state.name)
        outcome.confirmed = True
