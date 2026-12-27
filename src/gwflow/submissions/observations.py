"""Observe recorded submissions against their admitting schedulers."""

import json
from collections.abc import Callable
from contextlib import closing, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass
from functools import cache
from pathlib import Path

from gwf import Target
from gwf.backends import BackendStatus
from gwf.backends.base import TrackingBackend
from gwf.backends.exceptions import BackendError
from gwf.backends.local import LocalOps
from gwf.backends.slurm import SlurmOps
from gwf.exceptions import WorkflowError

from gwflow.attempts.submission_records import (
    archived_intent,
    earlier_admission_tokens,
    identity,
    intent_local_name,
    read_intent,
    read_recovery,
    read_rejection,
    recorded_intents,
    slurm_completion_failure,
    succeeded,
)
from gwflow.authoring.dependency_graph import ordered_targets
from gwflow.authoring.workflow import lifecycle_jobs
from gwflow.backends.factory import create_backend
from gwflow.backends.local import (
    LocalTerminationUnresolved,
    LocalWorkerUnavailable,
    ManagedLocalOps,
    local_termination_state,
)
from gwflow.backends.observation_deadline import observation_deadline
from gwflow.backends.slurm import ManagedSlurmOps
from gwflow.backends.slurm_observations import SlurmIdentityUnresolved, SlurmSubmissionAbsent
from gwflow.display.activity import activity as report_activity
from gwflow.display.diagnostics import report_error
from gwflow.inspection import observation_cache
from gwflow.inspection.errors import InspectionBlocker


@dataclass(frozen=True)
class CleanupJobs:
    """Activity needs the archive. Completion inspects the current admissions."""

    attempt: dict
    include_history: bool


_wait_scheduler_errors = ContextVar("gwflow_wait_scheduler_errors", default=None)
_cleanup_jobs: ContextVar[Callable[[], tuple[CleanupJobs, ...]] | None] = ContextVar("gwflow_cleanup_jobs", default=None)


@contextmanager
def cleanup_scheduler(ctx, jobs):
    """Keep live activity and accounting within one cleanup decision."""
    @cache
    def batch():
        return tuple(jobs)

    token = _cleanup_jobs.set(batch)
    try:
        with observation_cache.planning_pass(), create_backend(ctx.backend, ctx.working_dir, ctx.config) as backend:
            yield backend
    finally:
        _cleanup_jobs.reset(token)


@contextmanager
def waiting_observations():
    """Retain scheduler-query failures while inspecting independent disk evidence."""
    errors = []
    token = _wait_scheduler_errors.set(errors)
    try:
        yield errors
    finally:
        _wait_scheduler_errors.reset(token)


@contextmanager
def observation_backend(name, working_dir, config):
    """Only waiting may keep inspecting disk evidence after a connection fails."""
    try:
        backend = create_backend(name, working_dir, config)
    except LocalWorkerUnavailable as error:
        errors = _wait_scheduler_errors.get()
        if errors is None:
            raise
        errors.append(str(error))
        yield None
    else:
        with backend:
            yield backend


@dataclass
class JobObservation:
    local: str
    state: str
    intent: dict | None = None
    job_id: str | int | None = None
    reconcile: bool = False
    backend_state: BackendStatus = BackendStatus.UNKNOWN
    identity_conflict: bool = False
    slurm_history_absent: bool = False
    slurm_failure_receipt: dict | None = None
    pending_before_execution: bool = False

    @property
    def submission(self):
        return self.intent["submission"] if self.intent else None

    def queued_after_completion(self, task, installer, queued_names):
        # Submission-time dependencies alone cannot establish what Slurm is now
        # waiting for. Local dependencies are immutable on the admitting worker.
        waiting_for = self.intent.get("waiting_for_completions") if self.intent else None
        if (installer is None or installer.state != "active" or self.state != "active"
                or self.backend_state != BackendStatus.SUBMITTED or not isinstance(waiting_for, dict)
                or self.intent["backend"] != installer.intent["backend"] or waiting_for.get(task) != installer.submission):
            return False
        return queued_names.get(self.job_id) == self.submission


def backend_identity(backend, name):
    if isinstance(backend, (TrackingBackend, _LocalPluginObservation)):
        if isinstance(backend.ops, LocalOps):
            return {"name": "local", "working_dir": str(Path(backend.ops.working_dir).resolve())}
        if isinstance(backend.ops, SlurmOps):
            return {"name": "slurm"}
    return {"name": name}


@observation_cache.observation()
def observe(store, attempt, backend, name, *, check_admitting_local=False, allow_missing_accounting=False,
            for_recovery=False):
    """Inspect current admissions using the selected scheduler and recorded evidence."""
    # Resolve the selected admissions before reuse: the attempt's execution
    # identity alone does not identify a resubmission of the same job.
    with store.records(attempt).access():
        intents = {local: read_intent(store, attempt, local)
                   for local in lifecycle_jobs(ordered_targets(attempt["structure"]))}
        version = store.records(attempt).version()
    selected = backend_identity(backend, name)
    check_admitting_local = check_admitting_local and any(
        intent and intent["backend"].get("name") == "local" and intent["backend"] != selected
        for intent in intents.values())
    key = (store, id(backend), name, json.dumps(selected, sort_keys=True), check_admitting_local,
           allow_missing_accounting, for_recovery,
           json.dumps(attempt, sort_keys=True), json.dumps(intents, sort_keys=True), version)
    return observation_cache.reuse("jobs", key, lambda: observe_intents(store, attempt, backend, name, intents,
                                                             for_recovery=for_recovery,
                                                             check_admitting_local=check_admitting_local,
                                                             allow_missing_accounting=allow_missing_accounting))


@observation_cache.observation()
def observe_submissions(store, attempt, backend, name, *, for_recovery=False, intents=None):
    """Inspect all archived admissions, including superseded retry submissions."""
    observations = []
    if intents is None:
        intents = recorded_intents(store, attempt)
    prepare_slurm_observations(store, attempt, intents, backend)
    for intent in intents:
        local = intent_local_name(attempt, intent)
        observations.extend(observe_intents(store, attempt, backend, name, {local: intent}, historical=True,
                                     for_recovery=for_recovery, check_admitting_local=for_recovery).values())
    return observations


@observation_cache.observation()
def superseded_observations(store, attempt, backend, name, *, check_admitting_local=False, allow_missing_accounting=False,
                             for_recovery=False):
    """Observe every earlier admission in this attempt, including ordinary retries."""
    previous = []
    with store.records(attempt).access():
        selected = (read_intent(store, attempt, local) for local in lifecycle_jobs(attempt["executions"]))
        for token in earlier_admission_tokens(store, attempt, selected):
            intent = archived_intent(store, attempt, token)
            local = intent_local_name(attempt, intent)
            previous.append((local, intent))
    prepare_slurm_observations(store, attempt, (intent for _, intent in previous), backend)
    return [observe_intents(store, attempt, backend, name, {local: intent}, check_admitting_local=check_admitting_local,
                     for_recovery=for_recovery,
                     historical=True, allow_missing_accounting=allow_missing_accounting)[local]
            for local, intent in previous]


@observation_cache.observation()
def superseded_activity(store, attempt, backend, ctx, *, for_submission=False):
    observations = superseded_observations(store, attempt, backend, ctx.backend, check_admitting_local=True)
    _, error = observe_admitting_slurm(store, attempt, observations, backend, ctx, historical=True)
    if for_submission:
        mark_unresolved_slurm_failures(store, attempt, observations)
    elif error is not None:
        _wait_scheduler_errors.get().append(str(error))
    return [item for item in observations if not item.slurm_history_absent and item.state in ("active", "uncertain")]


class _LocalPluginObservation:
    """Combine the selected plugin's history with its worker's current identities."""

    def __init__(self, plugin, worker):
        self.plugin = plugin
        self.ops = worker

    def get_tracked_id(self, target):
        return self.plugin.get_tracked_id(target)

    def observe_submission(self, job_id, *, submission):
        worker = self.ops
        if worker.managed and job_id in worker.known_jobs:
            # Positive native activity, a conflicting name, or unresolved
            # termination outrank archived terminal state from an old session.
            current = worker.observe_submission(job_id, submission=submission)
            if worker.submission_names.get(job_id) != submission or current != BackendStatus.COMPLETED:
                return current
        target = Target(submission, [], [], {})
        state = self.plugin.status(target)
        if state == BackendStatus.UNKNOWN and job_id in worker.known_jobs:
            return worker.observe_submission(job_id, submission=submission)
        return state


@contextmanager
def submission_observer(backend, ctx):
    """Refresh the selected adapter while preserving its observation contract."""
    ops = getattr(backend, "ops", None)
    if ctx.backend in ("local", "slurm") or isinstance(ops, ManagedSlurmOps):
        selected = backend_identity(backend, ctx.backend)
        with create_backend(selected["name"], selected.get("working_dir", ctx.working_dir), ctx.config) as fresh:
            yield fresh
    elif isinstance(backend, TrackingBackend) and isinstance(ops, LocalOps):
        with closing(ManagedLocalOps(ops.working_dir)) as worker:
            worker.get_job_states(())
            yield _LocalPluginObservation(backend, worker)
    else:
        yield backend


@observation_cache.observation()
def observe_for_plan(store, attempt, backend, ctx, *, for_submission):
    observations = list(observe(store, attempt, backend, ctx.backend, check_admitting_local=for_submission).values())
    _, error = observe_admitting_slurm(store, attempt, observations, backend, ctx)
    jobs = {item.local: item for item in observations}
    if for_submission:
        finishing = jobs["gwflow_complete"]
        if error is not None and finishing.state == "complete" and finishing.intent["backend"] == {"name": "slurm"}:
            raise InspectionBlocker("submission_unresolved", f"Cannot verify Completion on the admitting Slurm "
                                    f"backend: {error}. Restore scheduler access and retry.") from error
        mark_unresolved_slurm_failures(store, attempt, observations)
    elif error is not None:
        _wait_scheduler_errors.get().append(str(error))
    return jobs


def observe_admitting_slurm(store, attempt, observations, backend, ctx, *, historical=False):
    ops = getattr(backend, "ops", None)
    if isinstance(ops, ManagedSlurmOps):
        return ops.active_queue_names, None
    ops, error = refresh_slurm_observations(store, attempt, observations, ctx, historical=historical)
    if error is not None and _wait_scheduler_errors.get() is None:
        report_error(error, "Observing the admitting Slurm backend")
    return ops.active_queue_names if ops is not None else set(), error


def mark_unresolved_slurm_failures(store, attempt, observations):
    for item in observations:
        # Worker failure precedes scheduler termination. When the original
        # identity is unavailable, only the operator can establish inactivity.
        if (item.state in ("failed", "cancelled") and item.intent["backend"] == {"name": "slurm"}
                and item.backend_state == BackendStatus.UNKNOWN and read_recovery(store, attempt, item.intent) is None):
            item.state = "uncertain"


def admitting_slurm(ctx):
    return observation_cache.resource(("slurm-activity", ctx.working_dir),
                                  lambda: create_backend("slurm", ctx.working_dir, ctx.config))


def refresh_slurm_observations(store, attempt, observations, ctx, *, historical=False, allow_missing_accounting=False):
    # Checked output can exist while Slurm is still finishing the Submission.
    jobs = [(index, item) for index, item in enumerate(observations)
            if item.intent and item.intent["backend"] == {"name": "slurm"}]
    if not jobs:
        return None, None
    try:
        slurm = admitting_slurm(ctx)
        prepare_slurm_observations(store, attempt, (item.intent for _, item in jobs), slurm)
    except (BackendError, OSError) as error:
        return None, error
    for index, item in jobs:
        observations[index] = observe_intents(store, attempt, slurm, "slurm", {item.local: item.intent}, historical=historical,
                                       tolerate_state_errors=True, allow_missing_accounting=allow_missing_accounting)[item.local]
    return slurm.ops, slurm.ops.query_error


def _slurm_ids(store, attempt, intents, *, tracking=None):
    for intent in intents:
        if intent is None or intent["backend"] != {"name": "slurm"}:
            continue
        try:
            ack = store.read(attempt, f"admissions/{intent['admission']}/ack.json", "submission-ack", **identity(intent))
        except (WorkflowError, OSError):
            # The individual observation retains its own unreadable-record error.
            continue
        job_id = ack.get("job_id") if ack else None
        if job_id is None and tracking is not None:
            job_id = tracking.get_tracked_id(Target(intent["submission"], [], [], {}))
        yield job_id


def prepare_slurm_observations(store, attempt, intents, backend):
    """Batch saved acknowledgements even when upstream tracking was lost."""
    ops = getattr(backend, "ops", None)
    if not isinstance(ops, ManagedSlurmOps):
        return
    batch = _cleanup_jobs.get()
    if batch is not None and ops.queue is None and ops.query_error is None:
        # Defer this until we encounter the admitting scheduler. Local-only
        # cleanup needs neither Slurm access nor another pass over records.
        ops.tracked_ids.clear()
        job_ids = []
        for scope in batch():
            selected = scope.attempt
            try:
                with store.records(selected).access():
                    recorded = (recorded_intents(store, selected) if scope.include_history else
                                (read_intent(store, selected, job) for job in lifecycle_jobs(selected["executions"])))
                    job_ids.extend(_slurm_ids(store, selected, recorded, tracking=backend))
            except (WorkflowError, OSError):
                # This is only prefetch. The attempt's own inspection rechecks
                # the records and reports any missing or malformed evidence.
                continue
        ops.prepare_observations(job_ids, allow_missing_accounting=True)
    ops.prepare_observations(_slurm_ids(store, attempt, intents))


def _local_active_submissions(working_dir):
    try:
        with observation_deadline(), closing(ManagedLocalOps(working_dir)) as ops:
            ops.get_job_states(())
            return ops.active_submissions
    except Exception as error:
        # Without a live identity, exact termination receipts and explicit
        # operator recovery retain their usual meanings.
        report_error(error, "Observing the admitting local scheduler")
        return {}


def _admitting_local_state(store, intent, *, live, rejected):
    scheduler_dir = intent["backend"].get("working_dir")
    if live and scheduler_dir is not None:
        active = observation_cache.reuse("local-activity", scheduler_dir, lambda: _local_active_submissions(scheduler_dir),
                                     select=lambda states: states.get(intent["submission"]))
        if active is not None:
            return active
    if rejected:
        return BackendStatus.UNKNOWN
    return local_termination_state(scheduler_dir or store.working_dir, intent["submission"])


def observe_intents(store, attempt, backend, name, intents, *, tolerate_state_errors=False, historical=False,
             check_admitting_local=False, allow_missing_accounting=False, for_recovery=False):
    prepare_slurm_observations(store, attempt, intents.values(), backend)
    return {
        local: _observe_job(store, attempt, local, intent, backend, name, historical=historical,
                            check_admitting_local=check_admitting_local, allow_missing_accounting=allow_missing_accounting,
                            for_recovery=for_recovery, tolerate_state_errors=tolerate_state_errors)
        if intent is not None else JobObservation(local, "pending")
        for local, intent in intents.items()
    }


@dataclass(frozen=True)
class _RecordedJob:
    saved_id: str | int | None
    rejected: bool
    outcome: dict | None
    failure: dict | None
    checked: bool


def _recorded_job(store, attempt, local, intent, historical):
    token = intent["admission"]
    with store.records(attempt).access():
        ack = store.read(attempt, f"admissions/{token}/ack.json", "submission-ack", **identity(intent))
        rejection = read_rejection(store, attempt, intent)
        outcome = store.read(attempt, f"admissions/{token}/outcome.json", "job-outcome", **identity(intent))
        failure = slurm_completion_failure(store, attempt, intent) if local == "gwflow_complete" else None
        if local != "gwflow_complete":
            checked = outcome is not None and outcome.get("state") == "complete"
        elif historical:
            # Archived diagnostics describe that operation's outcome, not its
            # eligibility to satisfy the currently selected completion work.
            operation = {**attempt, "operation": intent["operation"]}
            store.check_compaction_obligation(operation)
            checked = (outcome is not None and outcome.get("state") == "complete"
                       and outcome.get("compaction") is True
                       and outcome.get("operation") == intent["operation"])
        else:
            checked = succeeded(store, attempt, local, intent)
    # Preparation fallback can inspect producer paths, so it must happen
    # after releasing this attempt's lock.
    if local != "gwflow_complete" and not checked:
        checked = succeeded(store, attempt, local, intent)
    return _RecordedJob(ack.get("job_id") if ack else None, rejection is not None, outcome, failure, checked)


@dataclass
class _SchedulerEvidence:
    job_id: str | int | None
    mismatch: bool
    local_without_backend: bool
    state: BackendStatus = BackendStatus.UNKNOWN
    active_by_name: bool = False
    termination_unresolved: bool = False
    history_absent: bool = False
    recovery: dict | None = None
    unfinished: bool = False

    @property
    def unresolved(self):
        return self.mismatch or self.termination_unresolved

    def pending_before_execution(self, backend, submission):
        ops = getattr(backend, "ops", None)
        return self.state == BackendStatus.SUBMITTED and (
            not isinstance(ops, ManagedSlurmOps) or ops.pending_before_execution(self.job_id, submission))


def _query_scheduler(store, intent, backend, target, tracked_id, recorded, evidence, *,
                     check_admitting_local, allow_missing_accounting):
    ops = getattr(backend, "ops", None)
    if evidence.local_without_backend:
        return _admitting_local_state(store, intent, live=check_admitting_local, rejected=recorded.rejected)
    if isinstance(ops, ManagedLocalOps):
        verified = None if evidence.mismatch or recorded.rejected else evidence.job_id
        active = ops.active_without_verified_id(verified, intent["submission"])
        if active is not None:
            # Activity by name alone prevents retry but cannot support dependencies.
            evidence.active_by_name = True
            return active
        if recorded.rejected:
            return BackendStatus.UNKNOWN
        observer = backend if isinstance(backend, _LocalPluginObservation) else ops
        return observer.observe_submission(evidence.job_id, submission=intent["submission"])
    if isinstance(ops, ManagedSlurmOps):
        return ops.observe_submission(evidence.job_id, submission=intent["submission"],
                                      allow_missing_accounting=allow_missing_accounting)
    state = backend.status(target)
    if tracked_id is None and evidence.job_id is not None and isinstance(backend, TrackingBackend):
        with report_activity("Waiting for scheduler..."):
            return ops.get_job_states([evidence.job_id]).get(evidence.job_id, BackendStatus.UNKNOWN)
    return state


def _scheduler_evidence(store, attempt, intent, recorded, backend, name, *, check_admitting_local,
                        allow_missing_accounting, for_recovery, tolerate_state_errors):
    target = Target(intent["submission"], [], [], {})
    same_backend = backend is not None and intent["backend"] == backend_identity(backend, name)
    tracked_id = backend.get_tracked_id(target) if same_backend and hasattr(backend, "get_tracked_id") else None
    saved_id = recorded.saved_id
    mismatch = tracked_id is not None and saved_id is not None and tracked_id != saved_id
    job_id = saved_id if saved_id is not None else tracked_id
    foreign_local = not same_backend and intent["backend"].get("name") == "local"
    evidence = _SchedulerEvidence(job_id, mismatch, foreign_local)
    if not same_backend and not foreign_local:
        return evidence
    errors = _wait_scheduler_errors.get()
    try:
        with observation_deadline() if for_recovery or errors is not None else nullcontext():
            evidence.state = _query_scheduler(
                store, intent, backend, target, tracked_id, recorded, evidence,
                check_admitting_local=check_admitting_local, allow_missing_accounting=allow_missing_accounting)
    except Exception as error:
        _record_query_error(store, attempt, intent, evidence, error, errors,
                            allow_failure=for_recovery or tolerate_state_errors)
    ops = getattr(backend, "ops", None)
    evidence.unfinished = same_backend and isinstance(ops, ManagedSlurmOps) and intent["submission"] in ops.unfinished_queue_names
    return evidence


def _record_query_error(store, attempt, intent, evidence, error, errors, *, allow_failure):
    """Wait collects outages. Ordinary inspection needs evidence to suppress an error."""
    evidence.history_absent = isinstance(error, SlurmSubmissionAbsent) and not evidence.mismatch
    evidence.termination_unresolved = isinstance(error, LocalTerminationUnresolved)
    if not isinstance(error, SlurmIdentityUnresolved):
        if errors is not None:
            errors.append(str(error))
        elif not allow_failure and not (evidence.termination_unresolved and evidence.job_id is None):
            evidence.recovery = read_recovery(store, attempt, intent)
            if evidence.recovery is None:
                raise
    if errors is None:
        report_error(error, f"Observing submission {intent['submission']}")


def _job_status(local, recorded, evidence, recovery):
    """Apply evidence in order. Checked files do not overrule running or unresolved work."""
    state = evidence.state
    if evidence.unresolved and recovery is None:
        return "uncertain"
    if state in (BackendStatus.SUBMITTED, BackendStatus.RUNNING):
        return "uncertain" if evidence.local_without_backend else "active"
    if evidence.unfinished:
        return "uncertain"
    if local == "gwflow_complete" and state in (BackendStatus.FAILED, BackendStatus.CANCELLED):
        return "cancelled" if state == BackendStatus.CANCELLED else "failed"
    return _terminal_status(recorded, state)


def _terminal_status(recorded, state):
    if recorded.failure is not None:
        return recorded.failure["state"]
    if recorded.checked:
        return "complete"
    if recorded.rejected:
        return "pending"
    if recorded.outcome and recorded.outcome.get("state") == "failed":
        return "failed"
    if state == BackendStatus.CANCELLED:
        return "cancelled"
    if state in (BackendStatus.FAILED, BackendStatus.COMPLETED):
        # Scheduler exit status cannot stand in for checked file evidence.
        return "failed"
    return None


def _observe_job(store, attempt, local, intent, backend, name, *, historical, **options):
    recorded = _recorded_job(store, attempt, local, intent, historical)
    evidence = _scheduler_evidence(store, attempt, intent, recorded, backend, name, **options)
    if evidence.active_by_name:
        return JobObservation(local, "uncertain", intent, evidence.job_id,
                              backend_state=evidence.state, identity_conflict=evidence.mismatch)
    recovery = evidence.recovery
    if evidence.unresolved and recovery is None:
        recovery = read_recovery(store, attempt, intent)
    status = _job_status(local, recorded, evidence, recovery)
    if status is None:
        recovery = recovery or read_recovery(store, attempt, intent)
        status = "failed" if recovery is not None else "uncertain"
    reconcile = recorded.saved_id is None and evidence.job_id is not None and not evidence.mismatch
    return JobObservation(local, status, intent, evidence.job_id, reconcile, evidence.state,
                          evidence.mismatch and recovery is None, evidence.history_absent,
                          slurm_failure_receipt=recorded.failure,
                          pending_before_execution=evidence.pending_before_execution(backend, intent["submission"]))
