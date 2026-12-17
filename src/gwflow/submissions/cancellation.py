"""Resolve cancellation candidates and request cancellation by exact identity."""

from dataclasses import dataclass

from gwf import Target
from gwf.backends import BackendStatus
from gwf.backends.base import TrackingBackend
from gwf.backends.exceptions import BackendError
from gwf.exceptions import WorkflowError

from gwflow.attempts.submission_records import (
    archived_intent,
    earlier_admission_tokens,
    identity,
    read_intent,
    slurm_completion_failure,
)
from gwflow.authoring.dependency_graph import ordered_targets
from gwflow.authoring.names import local_job_name
from gwflow.authoring.workflow import lifecycle_jobs
from gwflow.backends.local import ManagedLocalOps
from gwflow.backends.slurm import ManagedSlurmOps
from gwflow.display.diagnostics import report_error
from gwflow.inspection import observation_cache
from gwflow.submissions.observations import (
    JobObservation,
    admitting_slurm,
    backend_identity,
    observe_intents,
    prepare_slurm_observations,
)
from gwflow.submissions.tracking import restore_job


@dataclass
class CancellationAdmission:
    local: str
    intent: dict | None = None
    error: Exception | None = None
    historical: bool = False


def cancellation_admissions(store, attempt):
    """Select current and earlier admissions, retaining independent record failures."""
    selected = []
    for local in lifecycle_jobs(ordered_targets(attempt["structure"])):
        candidate = CancellationAdmission(local)
        try:
            candidate.intent = read_intent(store, attempt, local)
        except Exception as error:
            candidate.error = error
        selected.append(candidate)
    # Valid current pointers already verify their archived copy. An unreadable
    # pointer keeps its error and its independent archive remains observable.
    for token in earlier_admission_tokens(store, attempt, (item.intent for item in selected)):
        candidate = CancellationAdmission(f"admission {token}", historical=True)
        try:
            candidate.intent = archived_intent(store, attempt, token)
            candidate.local = local_job_name(attempt["task"], candidate.intent["job"].rsplit("__", 1)[0])
        except Exception as error:
            candidate.error = error
        selected.append(candidate)
    return selected


def prepare_cancellation_observations(store, attempt, candidates, backend, ctx):
    """Batch Slurm IDs on the admitting scheduler, including after tracking loss."""
    foreign_slurm = None
    if ctx.backend == "local" and any(item.intent and item.intent["backend"] == {"name": "slurm"}
                                      for item in candidates):
        try:
            foreign_slurm = admitting_slurm(ctx)
        except (BackendError, OSError) as error:
            report_error(error, "Observing the admitting Slurm backend")
    prepare_slurm_observations(store, attempt, (item.intent for item in candidates), foreign_slurm or backend)
    return foreign_slurm


@observation_cache.observation()
def observe_cancellation(store, attempt, candidate, backend, name, foreign_slurm):
    """Resolve one admission even when its live state is unavailable."""
    if candidate.error is not None:
        raise candidate.error
    observer, observer_name = backend, name
    if foreign_slurm is not None and candidate.intent and candidate.intent["backend"] == {"name": "slurm"}:
        observer, observer_name = foreign_slurm, "slurm"
    item = observe_intents(store, attempt, observer, observer_name, {candidate.local: candidate.intent},
                    tolerate_state_errors=True, historical=candidate.historical,
                    allow_missing_accounting=observer is not backend)[candidate.local]
    if observer is not backend:
        if item.state == "uncertain" and item.submission in observer.ops.active_queue_names:
            raise WorkflowError("Slurm cannot verify the job ID for this active Submission name")
        # A verified Slurm observation covers earlier Submissions as well.
        # Only the selected backend may receive a cancellation request.
        if item.backend_state != BackendStatus.UNKNOWN:
            return item
    if candidate.historical and item.state not in ("complete", "pending"):
        # Recovery's inactivity assertion cannot resolve conflicting or missing
        # cancellation identities, even when it classified an unknown job failed.
        require_cancellation_identity(backend, name, item)
    return item


def cancellation_diagnostic_identity(store, attempt, candidate):
    """Retain valid saved identity after an observation fails, never authorize a request."""
    item = JobObservation(candidate.local, "uncertain", candidate.intent)
    try:
        if item.intent is None and not candidate.historical:
            item.intent = read_intent(store, attempt, candidate.local)
        if item.intent is not None:
            ack = store.read(attempt, f"admissions/{item.intent['admission']}/ack.json",
                             "submission-ack", **identity(item.intent))
            if ack is not None:
                item.job_id = ack.get("job_id")
    except Exception:
        # The caller already reports the observation failure. Preserve only
        # the records validated so far, without obscuring that original error.
        pass
    if item.intent and candidate.local == "gwflow_complete":
        try:
            item.slurm_failure_receipt = slurm_completion_failure(store, attempt, item.intent)
        except (WorkflowError, OSError):
            pass
    return item


def require_cancellation_identity(backend, name, observation):
    """Cancellation needs a known job identity, independently of live state."""
    if observation.intent["backend"] != backend_identity(backend, name):
        raise WorkflowError("recorded backend does not match the selected backend")
    if observation.job_id is None:
        raise WorkflowError("no recorded or tracked backend job ID")
    target = Target(observation.submission, [], [], {})
    tracked = backend.get_tracked_id(target) if hasattr(backend, "get_tracked_id") else None
    if tracked is not None and tracked != observation.job_id:
        raise WorkflowError("conflicting backend job IDs")
    if isinstance(getattr(backend, "ops", None), (ManagedLocalOps, ManagedSlurmOps)):
        backend.ops.require_cancellation_identity(observation.job_id, observation.submission)


def request_cancellation(backend, name, observation):
    """Use verified admission identity without recording any inactivity claim."""
    require_cancellation_identity(backend, name, observation)
    if isinstance(backend, TrackingBackend):
        restore_job(backend, observation.submission, observation.job_id)
    backend.cancel(Target(observation.submission, [], [], {}))
