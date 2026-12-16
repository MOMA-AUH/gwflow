"""Generation-specific admission and recovery over gwf's pinned backends.

Only this module knows how gwf 3.0.0 persists job tracking. Inspecting evidence
is read-only; restoration happens under the frontend guard during submission
or cancellation requests.
"""

from dataclasses import dataclass
from contextlib import ExitStack, closing, contextmanager, nullcontext
from contextvars import ContextVar
import json
from pathlib import Path
import time
from uuid import uuid4

from gwf import Target
from gwf.backends import BackendStatus
from gwf.backends.base import TrackingBackend
from gwf.backends.exceptions import BackendError
from gwf.backends.local import LocalOps
from gwf.backends.slurm import SlurmOps
from gwf.conf import FileConfig
from gwf.core import Context
from gwf.exceptions import WorkflowError
from gwf.scheduling import submit_backend

from gwflow.inspection import observation_cache as _observations
from gwflow.attempts import records as _records
from gwflow.backends.factory import create_backend
from gwflow.backends.local import (LocalSubmissionRejected, LocalTerminationUnresolved, LocalWorkerUnavailable, ManagedLocalOps,
                       local_termination_state)
from gwflow.display.activity import activity as report_activity
from gwflow.backends.observation_deadline import observation_deadline
from .diagnostics import report_error
from gwflow.inspection.errors import InspectionBlocker
from gwflow.backends.slurm import ManagedSlurmOps
from gwflow.backends.slurm_observations import SlurmAccountingUnavailable, SlurmIdentityUnresolved, SlurmSubmissionAbsent
from gwflow.authoring.dependency_graph import ordered_targets, target_dependencies
from gwflow.attempts.identifiers import valid_identifier as _uuid
from gwflow.authoring.workflow import lifecycle_jobs


_wait_scheduler_errors = ContextVar("gwflow_wait_scheduler_errors", default=None)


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


@dataclass
class SubmissionOutcome:
    """What this frontend invocation knows about one planned backend call."""

    task: str
    local: str
    submission: str | None = None
    entered: bool = False  # Backend acceptance is possible unless explicitly rejected.
    confirmed: bool = False
    job_id: str | int | None = None
    attempt: str | None = None
    failed: bool = False


@dataclass
class RecoveryOutcome:
    """Invocation receipt retained before a resolution write can fail."""

    submission: str
    confirmed: bool = False


def backend_identity(backend, name):
    if isinstance(backend, (TrackingBackend, _LocalPluginObservation)):
        if isinstance(backend.ops, LocalOps):
            return {"name": "local", "working_dir": str(Path(backend.ops.working_dir).resolve())}
        if isinstance(backend.ops, SlurmOps):
            return {"name": "slurm"}
    return {"name": name}


def predecessors(attempt, local):
    if local == "gwflow_prepare":
        return []
    if local == "gwflow_complete":
        return sorted(attempt["executions"])
    return ["gwflow_prepare", *target_dependencies(attempt["structure"], local)]


def submission_name(job, admission):
    return f"{job}__{admission}"


def _valid_dependencies(attempt, local, dependencies):
    if not isinstance(dependencies, list) or len(dependencies) != len(predecessors(attempt, local)):
        return False
    for dependency, expected in zip(dependencies, predecessors(attempt, local)):
        if (not isinstance(dependency, dict) or set(dependency) != {"local", "job", "admission", "submission", "backend"}
                or dependency["local"] != expected or not _uuid(dependency["admission"])
                or not _known_job(attempt, dependency["job"], expected)
                or dependency["submission"] != submission_name(dependency["job"], dependency["admission"])
                or not isinstance(dependency["backend"], dict)):
            return False
    return True


def intent_path(attempt, local):
    generation = attempt["jobs"][local].rsplit("__", 1)[-1]
    return f"submissions/{generation}/{local}-intent.json"


def _known_job(attempt, job, local=None):
    if not isinstance(job, str):
        return False
    prefix, _, generation = job.rpartition("__")
    names = [local] if local is not None else lifecycle_jobs(attempt["executions"])
    return _uuid(generation) and prefix in {f"{attempt['task']}__{name}" for name in names}


@_records.observing
def read_intent(store, attempt, local):
    path = intent_path(attempt, local)
    record = store.read(attempt, path, "submission-intent", **store.job_identity(attempt, local))
    if record is None:
        if store.exists(attempt, path):
            raise InspectionBlocker("submission_unresolved", f"Malformed submission intent for {attempt['task']}__{local}")
        for previous in recorded_intents(store, attempt):
            if previous["job"] == attempt["jobs"][local] and read_rejection(store, attempt, previous) is None:
                raise InspectionBlocker("submission_unresolved", f"unresolved submission: {previous['submission']}; current intent is missing")
        return None
    admission = record.get("admission")
    if (not _uuid(admission) or record.get("submission") != submission_name(attempt["jobs"][local], admission)
            or record.get("producers") != (attempt["producers"] if local == "gwflow_prepare" else {})
            or not isinstance(record.get("backend"), dict) or not _valid_dependencies(attempt, local, record.get("dependencies"))
            or store.read(attempt, f"admissions/{admission}/intent.json", "submission-intent") != record):
        raise InspectionBlocker("submission_unresolved", f"Malformed submission intent for {attempt['task']}__{local}")
    return record


def _recorded_admission_tokens(store, attempt):
    # A recovery receipt still identifies an admission if its archive is lost.
    records = store.records(attempt)
    return sorted(set(records.names("admissions")).union(records.names("recoveries")))


@_records.observing
def recorded_intents(store, attempt):
    """Read archived submission identities, including replaced retry admissions."""
    return [_archived_intent(store, attempt, token)
            for token in _recorded_admission_tokens(store, attempt)]


def _archived_intent(store, attempt, token):
    if not _uuid(token):
        raise InspectionBlocker("submission_unresolved", "Malformed admission archive")
    record = store.read(attempt, f"admissions/{token}/intent.json", "submission-intent")
    if (record is None or record.get("admission") != token
            or not _known_job(attempt, record.get("job"))
            or record.get("submission") != submission_name(record["job"], token)
            or not isinstance(record.get("backend"), dict)):
        raise InspectionBlocker("submission_unresolved", f"unresolved submission: admission {token} has unreadable history")
    return record


def identity(intent):
    return {key: intent[key] for key in ("job", "admission", "submission", "backend")}


def read_rejection(store, attempt, intent):
    return store.read(attempt, f"admissions/{intent['admission']}/rejected.json", "submission-rejected",
                      **identity(intent))


def slurm_completion_failure(store, attempt, intent):
    if intent["backend"] != {"name": "slurm"}:
        return None
    path = f"admissions/{intent['admission']}/slurm-failure.json"
    record = store.read(attempt, path, "slurm-completion-failure", **identity(intent))
    if record is None and not store.exists(attempt, path):
        return None
    if record is None or record.get("state") not in ("failed", "cancelled"):
        raise WorkflowError(f"Malformed Slurm Completion failure for {intent['submission']}")
    return record


def _recovery_path(intent, source_attempt):
    group = "recoveries" if source_attempt is None else "transition-recoveries"
    return f"{group}/{intent['admission']}/recovery.json"


@_records.observing
def read_recovery(store, attempt, intent, *, source_attempt=None):
    path = _recovery_path(intent, source_attempt)
    expected = {} if source_attempt is None else {"source_attempt": source_attempt}
    record = store.read(attempt, path, "operator-recovery", **identity(intent), **expected)
    if record is None and not store.exists(attempt, path):
        return None
    if (record is None or record.get("assertion") != "whole-task-inactive"
            or not _uuid(record.get("recovery")) or type(record.get("asserted_at_ns")) is not int
            or record["asserted_at_ns"] <= 0):
        raise WorkflowError(f"Malformed operator recovery for {intent['submission']}")
    return record


def resolve_submissions(store, attempt, backend, ctx):
    unresolved = []
    for source in _replacement_attempts(store, attempt):
        # An inactivity assertion cannot repair a missing current intent.
        for local in lifecycle_jobs(source["executions"]):
            read_intent(store, source, local)
        source_id = source["attempt"] if source["attempt"] != attempt["attempt"] else None
        if source_id is None:
            observations = observe_submissions(store, source, backend, ctx.backend, for_recovery=True)
            with _observations.observation():
                active_names, _ = _observe_admitting_slurm(store, source, observations, backend, ctx, historical=True)
                _mark_unresolved_slurm_failures(store, source, observations)
        else:
            observations, ops, error = _replacement_observations(store, source, backend, ctx, for_recovery=True)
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
        store.publish(attempt, _recovery_path(item.intent, source_id), "operator-recovery",
                      **identity(item.intent), **source_identity, recovery=recovery, asserted_at_ns=asserted_at,
                      assertion="whole-task-inactive", observed_job_id=item.job_id,
                      observed_backend_state=item.backend_state.name)
        outcome.confirmed = True


def success_evidence(store, attempt, local, intent):
    token = intent["admission"]
    if local == "gwflow_prepare":
        record = store.input_baseline(attempt)
    else:
        record = store.checked_target(attempt, local, check_files=False)
    return record is not None and record.get("admission") == token


def succeeded(store, attempt, local, intent):
    if local == "gwflow_complete":
        return store.compaction_succeeded(attempt, intent)
    outcome = store.read(attempt, f"admissions/{intent['admission']}/outcome.json", "job-outcome", **identity(intent))
    if outcome is not None and outcome.get("state") == "complete":
        return True
    try:
        return success_evidence(store, attempt, local, intent)
    except (WorkflowError, OSError):
        return False


def dependencies_current(attempt, intent):
    return all(item["job"] == attempt["jobs"][item["local"]] for item in intent["dependencies"])


def require_dependencies(store, attempt, intent):
    if not dependencies_current(attempt, intent):
        raise WorkflowError("Scheduled dependency execution generation was replaced")
    for dependency in intent["dependencies"]:
        previous = store.read(attempt, f"admissions/{dependency['admission']}/intent.json", "submission-intent")
        expected = {key: value for key, value in dependency.items() if key != "local"}
        if previous is None or identity(previous) != expected:
            raise WorkflowError("Scheduled dependency generation does not match")
        if not succeeded(store, attempt, dependency["local"], previous):
            raise WorkflowError("Scheduled dependency lacks checked success evidence")


@_observations.observation()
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
    return _observations.reuse("jobs", key, lambda: _observe(store, attempt, backend, name, intents,
                                                             for_recovery=for_recovery,
                                                             check_admitting_local=check_admitting_local,
                                                             allow_missing_accounting=allow_missing_accounting))


@_observations.observation()
def observe_submissions(store, attempt, backend, name, *, for_recovery=False):
    """Inspect all archived admissions, including superseded retry submissions."""
    observations = []
    intents = recorded_intents(store, attempt)
    prepare_slurm_observations(store, attempt, intents, backend)
    for intent in intents:
        local = intent["job"].removeprefix(attempt["task"] + "__").rsplit("__", 1)[0]
        observations.extend(_observe(store, attempt, backend, name, {local: intent}, historical=True,
                                     for_recovery=for_recovery, check_admitting_local=for_recovery).values())
    return observations


@dataclass
class CancellationAdmission:
    local: str
    intent: dict | None = None
    error: Exception | None = None
    historical: bool = False


def _earlier_admission_tokens(store, attempt, current_intents):
    selected = {intent["admission"] for intent in current_intents if intent is not None}
    return [token for token in _recorded_admission_tokens(store, attempt) if token not in selected]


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
    for token in _earlier_admission_tokens(store, attempt, (item.intent for item in selected)):
        candidate = CancellationAdmission(f"admission {token}", historical=True)
        try:
            candidate.intent = _archived_intent(store, attempt, token)
            candidate.local = candidate.intent["job"].removeprefix(attempt["task"] + "__").rsplit("__", 1)[0]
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
            foreign_slurm = _admitting_slurm(ctx)
        except (BackendError, OSError) as error:
            report_error(error, "Observing the admitting Slurm backend")
    prepare_slurm_observations(store, attempt, (item.intent for item in candidates), foreign_slurm or backend)
    return foreign_slurm


@_observations.observation()
def observe_cancellation(store, attempt, candidate, backend, name, foreign_slurm):
    """Resolve one admission even when its live state is unavailable."""
    if candidate.error is not None:
        raise candidate.error
    observer, observer_name = backend, name
    if foreign_slurm is not None and candidate.intent and candidate.intent["backend"] == {"name": "slurm"}:
        observer, observer_name = foreign_slurm, "slurm"
    item = _observe(store, attempt, observer, observer_name, {candidate.local: candidate.intent},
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


@_observations.observation()
def _superseded_observations(store, attempt, backend, name, *, check_admitting_local=False, allow_missing_accounting=False,
                             for_recovery=False):
    """Observe every earlier admission in this attempt, including ordinary retries."""
    previous = []
    with store.records(attempt).access():
        selected = (read_intent(store, attempt, local) for local in lifecycle_jobs(attempt["executions"]))
        for token in _earlier_admission_tokens(store, attempt, selected):
            intent = _archived_intent(store, attempt, token)
            local = intent["job"].removeprefix(attempt["task"] + "__").rsplit("__", 1)[0]
            previous.append((local, intent))
    prepare_slurm_observations(store, attempt, (intent for _, intent in previous), backend)
    return [_observe(store, attempt, backend, name, {local: intent}, check_admitting_local=check_admitting_local,
                     for_recovery=for_recovery,
                     historical=True, allow_missing_accounting=allow_missing_accounting)[local]
            for local, intent in previous]


@_observations.observation()
def superseded_activity(store, attempt, backend, ctx, *, for_submission=False):
    observations = _superseded_observations(store, attempt, backend, ctx.backend, check_admitting_local=True)
    _, error = _observe_admitting_slurm(store, attempt, observations, backend, ctx, historical=True)
    if for_submission:
        _mark_unresolved_slurm_failures(store, attempt, observations)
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


def require_inactive_history(store, attempt, backend, ctx, *, before_submit=False, check_finisher=False):
    """Protect an admission from earlier work and a still-selected dependent Completion."""
    with ExitStack() as resources:
        finisher = None
        if before_submit:
            resources.enter_context(_observations.planning_pass())
            with store.records(attempt).access():
                selected = {local: read_intent(store, attempt, local) for local in lifecycle_jobs(attempt["executions"])}
                finisher = selected["gwflow_complete"] if check_finisher else None
                if finisher is None and not _earlier_admission_tokens(store, attempt, selected.values()):
                    return
            backend = resources.enter_context(submission_observer(backend, ctx))
        conflicts = superseded_activity(store, attempt, backend, ctx, for_submission=True)
        if conflicts:
            raise WorkflowError(f"Task {attempt['task']}: unresolved or active earlier submissions prevent submission: "
                                + ", ".join(item.submission for item in conflicts))
        if finisher is not None:
            job = observe_for_plan(store, attempt, backend, ctx, for_submission=True)["gwflow_complete"]
            if job.state == "uncertain" or job.state == "active" and not job.pending_before_execution:
                raise WorkflowError(f"Task {attempt['task']}: unresolved or active dependent Completion prevents "
                                    f"submission: {job.submission}")


@_observations.observation()
def observe_for_plan(store, attempt, backend, ctx, *, for_submission):
    observations = list(observe(store, attempt, backend, ctx.backend, check_admitting_local=for_submission).values())
    _, error = _observe_admitting_slurm(store, attempt, observations, backend, ctx)
    jobs = {item.local: item for item in observations}
    if for_submission:
        finishing = jobs["gwflow_complete"]
        if error is not None and finishing.state == "complete" and finishing.intent["backend"] == {"name": "slurm"}:
            raise InspectionBlocker("submission_unresolved", f"Cannot verify Completion on the admitting Slurm "
                                    f"backend: {error}. Restore scheduler access and retry.") from error
        _mark_unresolved_slurm_failures(store, attempt, observations)
    elif error is not None:
        _wait_scheduler_errors.get().append(str(error))
    return jobs


@_observations.planning_pass()
def producer_dependency(store, attempt, completion, backend, ctx):
    """Return a freshly verified active dependency, or validate checked output."""
    error = None
    original = completion
    if completion.intent["backend"] == {"name": "slurm"}:
        current = [completion]
        _, error = _refresh_slurm_observations(store, attempt, current, ctx)
        completion = current[0]
    elif completion.state == "active" and completion.intent["backend"]["name"] == "local":
        with submission_observer(backend, ctx) as observer:
            completion = _observe(store, attempt, observer, ctx.backend,
                                  {"gwflow_complete": completion.intent}, check_admitting_local=True)["gwflow_complete"]
    if error is None and original.state == "active" and completion.state == "active":
        if (completion.job_id is None or completion.job_id != original.job_id
                or completion.intent["backend"] != backend_identity(backend, ctx.backend)):
            raise WorkflowError(f"Unresolved producer Completion submission: {completion.submission}")
        return completion
    if error is not None or completion.state != "complete":
        if (completion.intent["backend"] == {"name": "slurm"} and completion.state in ("failed", "cancelled")
                and completion.backend_state in (BackendStatus.FAILED, BackendStatus.CANCELLED)):
            # Keep the scheduler's finding separate from the worker's checked
            # outcome. A later absence from accounting cannot undo this refusal.
            store.publish(attempt, f"admissions/{completion.intent['admission']}/slurm-failure.json",
                          "slurm-completion-failure", **identity(completion.intent),
                          job_id=completion.job_id, state=completion.state)
        raise WorkflowError(f"Producer {attempt['task']} Completion submission {completion.submission} "
                            f"cannot satisfy its consumer: {error or completion.state}. Run again.")
    if not store.execution_ready(attempt):
        raise WorkflowError(f"Producer {attempt['task']} lacks checked Completion or required record compaction")


@_observations.observation()
def _replacement_observations(store, attempt, backend, ctx, *, for_recovery=False):
    ops = getattr(backend, "ops", None)
    selected_slurm = isinstance(ops, ManagedSlurmOps)
    jobs = observe(store, attempt, backend, ctx.backend, check_admitting_local=True,
                   allow_missing_accounting=True, for_recovery=for_recovery)
    earlier = _superseded_observations(store, attempt, backend, ctx.backend, check_admitting_local=True,
                                       allow_missing_accounting=True, for_recovery=for_recovery)
    observations = list(jobs.values())
    if selected_slurm:
        error = ops.query_error
    else:
        ops, error = _refresh_slurm_observations(store, attempt, observations, ctx, allow_missing_accounting=True)
        if earlier:
            earlier_ops, earlier_error = _refresh_slurm_observations(store, attempt, earlier, ctx, historical=True,
                                                                    allow_missing_accounting=True)
            ops = ops or earlier_ops
            error = error or earlier_error
    # Superseding a Submission already required inactivity. Expired history
    # cannot undo that decision, but any new exact activity still protects it.
    observations.extend(item for item in earlier if not item.slurm_history_absent)
    _mark_unresolved_slurm_failures(store, attempt, observations)
    return observations, ops, error


@_observations.observation()
def activity(store, attempt, backend, ctx, *, transition=None):
    observations, ops, error = _replacement_observations(store, attempt, backend, ctx)
    if error is not None:
        slurm_jobs = [item for item in observations if item.intent and item.intent["backend"] == {"name": "slurm"}]
        # A failed accounting batch cannot overrule the verified live queue,
        # other batches, or a recovery receipt for the exact failed Submission.
        use_job_evidence = (isinstance(error, SlurmAccountingUnavailable)
                            and any(item.state in ("failed", "cancelled", "uncertain", "active") for item in slurm_jobs))
        if slurm_jobs and not use_job_evidence:
            raise InspectionBlocker("submission_unresolved", f"Cannot establish activity on the admitting Slurm "
                                    f"backend: {error}. Restore scheduler access and retry.") from error
    conflicts = [item for item in observations if item.state in ("active", "uncertain")]
    if transition is None or attempt["attempt"] == transition["attempt"]:
        return conflicts
    unfinished = ops.unfinished_queue_names if ops is not None else set()
    return [item for item in conflicts if item.state == "active"
            or item.backend_state in (BackendStatus.SUBMITTED, BackendStatus.RUNNING)
            or item.intent["backend"] == {"name": "slurm"} and item.submission in unfinished
            or read_recovery(store, transition, item.intent, source_attempt=attempt["attempt"]) is None]


def require_compatible_activity(jobs, backend_name):
    if backend_name != "slurm":
        foreign = [item.submission for item in jobs.values()
                   if item.state == "active" and item.intent["backend"] == {"name": "slurm"}]
        if foreign:
            raise InspectionBlocker("activity_conflict", f"The {backend_name} backend cannot depend on active Slurm "
                                    "submissions: " + ", ".join(foreign))


def _observe_admitting_slurm(store, attempt, observations, backend, ctx, *, historical=False):
    ops = getattr(backend, "ops", None)
    if isinstance(ops, ManagedSlurmOps):
        return ops.active_queue_names, None
    ops, error = _refresh_slurm_observations(store, attempt, observations, ctx, historical=historical)
    if error is not None and _wait_scheduler_errors.get() is None:
        report_error(error, "Observing the admitting Slurm backend")
    return ops.active_queue_names if ops is not None else set(), error


def _mark_unresolved_slurm_failures(store, attempt, observations):
    for item in observations:
        # Worker failure precedes scheduler termination. When the original
        # identity is unavailable, only the operator can establish inactivity.
        if (item.state in ("failed", "cancelled") and item.intent["backend"] == {"name": "slurm"}
                and item.backend_state == BackendStatus.UNKNOWN and read_recovery(store, attempt, item.intent) is None):
            item.state = "uncertain"


def _admitting_slurm(ctx):
    return _observations.resource(("slurm-activity", ctx.working_dir),
                                  lambda: create_backend("slurm", ctx.working_dir, ctx.config))


def _refresh_slurm_observations(store, attempt, observations, ctx, *, historical=False, allow_missing_accounting=False):
    # Checked output can exist while Slurm is still finishing the Submission.
    jobs = [(index, item) for index, item in enumerate(observations)
            if item.intent and item.intent["backend"] == {"name": "slurm"}]
    if not jobs:
        return None, None
    try:
        slurm = _admitting_slurm(ctx)
        prepare_slurm_observations(store, attempt, (item.intent for _, item in jobs), slurm)
    except (BackendError, OSError) as error:
        return None, error
    for index, item in jobs:
        observations[index] = _observe(store, attempt, slurm, "slurm", {item.local: item.intent}, historical=historical,
                                       tolerate_state_errors=True, allow_missing_accounting=allow_missing_accounting)[item.local]
    return slurm.ops, slurm.ops.query_error


def prepare_slurm_observations(store, attempt, intents, backend):
    """Batch saved acknowledgements even when upstream tracking was lost."""
    if not isinstance(getattr(backend, "ops", None), ManagedSlurmOps):
        return
    job_ids = []
    for intent in intents:
        if intent is None or intent["backend"] != {"name": "slurm"}:
            continue
        try:
            ack = store.read(attempt, f"admissions/{intent['admission']}/ack.json", "submission-ack", **identity(intent))
        except (WorkflowError, OSError):
            # The individual observation retains its own unreadable-record error.
            continue
        if ack is not None:
            job_ids.append(ack.get("job_id"))
    backend.ops.prepare_observations(job_ids)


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
        active = _observations.reuse("local-activity", scheduler_dir, lambda: _local_active_submissions(scheduler_dir),
                                     select=lambda states: states.get(intent["submission"]))
        if active is not None:
            return active
    if rejected:
        return BackendStatus.UNKNOWN
    return local_termination_state(scheduler_dir or store.working_dir, intent["submission"])


def _observe(store, attempt, backend, name, intents, *, tolerate_state_errors=False, historical=False,
             check_admitting_local=False, allow_missing_accounting=False, for_recovery=False):
    prepare_slurm_observations(store, attempt, intents.values(), backend)
    observations = {}
    for local, intent in intents.items():
        if intent is None:
            observations[local] = JobObservation(local, "pending")
            continue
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
        recovery = None
        termination_unresolved = False
        slurm_history_absent = False
        target = Target(intent["submission"], [], [], {})
        tracked_id, state = None, BackendStatus.UNKNOWN
        same_backend = backend is not None and intent["backend"] == backend_identity(backend, name)
        ops = getattr(backend, "ops", None)
        if same_backend:
            tracked_id = backend.get_tracked_id(target) if hasattr(backend, "get_tracked_id") else None
        saved_id = ack.get("job_id") if ack else None
        mismatch = tracked_id is not None and saved_id is not None and tracked_id != saved_id
        job_id = saved_id if saved_id is not None else tracked_id
        local_without_backend = not same_backend and intent["backend"].get("name") == "local"
        if same_backend or local_without_backend:
            try:
                with observation_deadline() if for_recovery or _wait_scheduler_errors.get() is not None else nullcontext():
                    if local_without_backend:
                        state = _admitting_local_state(store, intent, live=check_admitting_local,
                                                       rejected=rejection is not None)
                    elif isinstance(ops, ManagedLocalOps):
                        active = ops.active_without_verified_id(None if mismatch or rejection else job_id,
                                                                intent["submission"])
                        if active is not None:
                            # The worker can establish activity by name alone. Without
                            # a verified ID we cannot attach dependencies or retry.
                            observations[local] = JobObservation(local, "uncertain", intent, job_id,
                                                                 backend_state=active, identity_conflict=mismatch)
                            continue
                        if rejection is None:
                            observer = backend if isinstance(backend, _LocalPluginObservation) else ops
                            state = observer.observe_submission(job_id, submission=intent["submission"])
                    elif isinstance(ops, ManagedSlurmOps):
                        state = ops.observe_submission(job_id, submission=intent["submission"],
                                                       allow_missing_accounting=allow_missing_accounting)
                    else:
                        state = backend.status(target)
                        if tracked_id is None and job_id is not None and isinstance(backend, TrackingBackend):
                            with report_activity("Waiting for scheduler..."):
                                state = backend.ops.get_job_states([job_id]).get(job_id, BackendStatus.UNKNOWN)
            except Exception as error:
                slurm_history_absent = isinstance(error, SlurmSubmissionAbsent) and not mismatch
                termination_unresolved = isinstance(error, LocalTerminationUnresolved)
                errors = _wait_scheduler_errors.get()
                if errors is not None and not isinstance(error, SlurmIdentityUnresolved):
                    errors.append(str(error))
                # A missing backend ID already has structured unresolved-job
                # guidance. Keep that observation uncertain even when checked
                # output exists, instead of replacing it with a query error.
                elif (not for_recovery and not tolerate_state_errors and not (termination_unresolved and job_id is None)
                      and not isinstance(error, SlurmIdentityUnresolved)):
                    recovery = read_recovery(store, attempt, intent)
                    if recovery is None:
                        raise
                if errors is None:
                    report_error(error, f"Observing submission {intent['submission']}")
                state = BackendStatus.UNKNOWN
        if (mismatch or termination_unresolved) and recovery is None:
            recovery = read_recovery(store, attempt, intent)
        if (mismatch or termination_unresolved) and recovery is None:
            status = "uncertain"
        elif state in (BackendStatus.SUBMITTED, BackendStatus.RUNNING):
            # A different scheduler cannot attach a dependency to this live job.
            status = "uncertain" if local_without_backend else "active"
        elif same_backend and isinstance(ops, ManagedSlurmOps) and intent["submission"] in ops.unfinished_queue_names:
            # Checked work can be on disk while Slurm is still finishing the
            # Submission. Its exact name protects it even without a verified ID.
            status = "uncertain"
        elif local == "gwflow_complete" and state in (BackendStatus.FAILED, BackendStatus.CANCELLED):
            status = "cancelled" if state == BackendStatus.CANCELLED else "failed"
        elif failure is not None:
            status = failure["state"]
        elif checked:
            status = "complete"
        elif rejection is not None:
            status = "pending"
        elif outcome and outcome.get("state") == "failed":
            status = "failed"
        elif state == BackendStatus.FAILED:
            status = "failed"
        elif state == BackendStatus.CANCELLED:
            status = "cancelled"
        elif state == BackendStatus.COMPLETED:
            # Scheduler exit status cannot stand in for checked file evidence.
            status = "failed"
        else:
            recovery = recovery or read_recovery(store, attempt, intent)
            status = "failed" if recovery is not None else "uncertain"
        observations[local] = JobObservation(local, status, intent, job_id,
                                             saved_id is None and job_id is not None and not mismatch, state,
                                             mismatch and recovery is None, slurm_history_absent,
                                             slurm_failure_receipt=failure,
                                             pending_before_execution=(state == BackendStatus.SUBMITTED and
                                                 (not isinstance(ops, ManagedSlurmOps) or
                                                  ops.pending_before_execution(job_id, intent["submission"]))))
    return observations


def acknowledge(store, attempt, intent, job_id):
    store.publish(attempt, f"admissions/{intent['admission']}/ack.json", "submission-ack",
                  **identity(intent), job_id=job_id)


def _replacement_attempts(store, attempt):
    """Include predecessors until the selected initialization has finished."""
    checked = set()
    while attempt is not None:
        if attempt["attempt"] in checked:
            raise WorkflowError("Cyclic previous-attempt initialization evidence")
        checked.add(attempt["attempt"])
        yield attempt
        if store.read(attempt, "ready.json", "ready") is not None:
            break
        attempt = store.initialization_previous(attempt)


def consumer_activity(store, backend, ctx, *, producers=None, attempts=None):
    """Recorded bindings protect producers even when a consumer is not loaded."""
    consumers = {}
    protected = None
    if producers is not None:
        protected = {(producer["task"], producer["attempt"]) for current in producers
                     for producer in _replacement_attempts(store, current)}
        if not protected:
            return consumers
    current = store.recorded_tasks() if attempts is None else attempts
    for selected in current:
        for attempt in _replacement_attempts(store, selected):
            bindings = [binding for binding in attempt["producers"].items()
                        if protected is None or binding in protected]
            if not bindings:
                continue
            active = activity(store, attempt, backend, ctx, transition=selected)
            if active:
                for binding in bindings:
                    tasks = consumers.setdefault(binding, {})
                    tasks.setdefault(attempt["task"], []).extend(active)
    return consumers


@dataclass
class ReplacementActivity:
    submissions: list
    consumers: dict

    @property
    def unresolved_consumer_submissions(self):
        return [item.submission for jobs in self.consumers.values() for item in jobs if item.state == "uncertain"]

    @property
    def reason_code(self):
        unresolved = any(item.state == "uncertain" for item in self.submissions)
        return "submission_unresolved" if unresolved or self.unresolved_consumer_submissions else "activity_conflict"

    @property
    def reason(self):
        if self.submissions:
            return "Unresolved or active work blocks replacement: " + ", ".join(item.submission for item in self.submissions)
        if self.consumers:
            reason = "Active consumers block replacement: " + ", ".join(self.consumers)
            uncertain = self.unresolved_consumer_submissions
            if uncertain:
                reason += ". Unresolved submissions: " + ", ".join(uncertain)
            return reason
        return None


def replacement_activity(store, attempt, backend, ctx, consumers):
    """Observe the attempt and any previous results protected by initialization."""
    observed = ReplacementActivity([], {})
    for source in _replacement_attempts(store, attempt):
        jobs = activity(store, source, backend, ctx, transition=attempt)
        observed.submissions.extend(jobs)
        for name, bound in consumers.get((source["task"], source["attempt"]), {}).items():
            observed.consumers.setdefault(name, []).extend(bound)
    return observed


def require_installation_inactive(store, attempt, directory):
    """Check every other Submission immediately before removing installed results."""
    finishing = read_intent(store, attempt, "gwflow_complete")
    if finishing is None or finishing["admission"] != store.runtime_admission:
        raise WorkflowError("Completion no longer owns the selected Submission")
    name = finishing["backend"]["name"]
    config = FileConfig.load(Path(directory) / ".gwfconf.json")
    ctx = Context(directory, config, name, None, None)
    with _observations.planning_pass(), create_backend(name, directory, config) as backend:
        ops = getattr(backend, "ops", None)
        if isinstance(ops, ManagedSlurmOps):
            # Fetch remaining dependencies in the same live identity snapshot.
            ops.installation_queue = {}
        consumers = consumer_activity(store, backend, ctx, producers=[attempt])
        conflicts = replacement_activity(store, attempt, backend, ctx, consumers)
        # This exact Completion owns the installation. Every other producer
        # Submission, including an earlier Completion, still protects it.
        installer = next((job for job in conflicts.submissions if job.submission == finishing["submission"]), None)
        conflicts.submissions = [job for job in conflicts.submissions if job is not installer]
        queued_names = {}
        if installer and conflicts.consumers:
            if isinstance(ops, ManagedSlurmOps):
                queued_names = ops.queued_behind(installer.job_id, installer.submission)
            elif isinstance(ops, ManagedLocalOps) and ops.managed:
                queued_names = ops.submission_names
        for task, jobs in list(conflicts.consumers.items()):
            blocking = [job for job in jobs if not job.queued_after_completion(attempt["task"], installer, queued_names)]
            if blocking:
                conflicts.consumers[task] = blocking
            else:
                del conflicts.consumers[task]
        if conflicts.reason:
            raise WorkflowError(f"Task {attempt['task']}: {conflicts.reason}")


def _restore_job(backend, submission, job_id):
    # gwf 3 persists tracking only after a change. The frontend guard covers
    # this restoration and close(), so it cannot overwrite a later admission.
    if backend._tracked_jobs.get(submission) != job_id:
        backend._tracked_jobs[submission] = job_id
        backend._changed = True


def restore_tracking(backend, name, observations):
    """Restore known IDs only during run, so gwf can encode dependency IDs."""
    if isinstance(backend, TrackingBackend):
        for observation in observations.values():
            if (observation.job_id is not None and observation.state != "uncertain"
                    and observation.intent["backend"] == backend_identity(backend, name)):
                _restore_job(backend, observation.submission, observation.job_id)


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
        _restore_job(backend, observation.submission, observation.job_id)
    backend.cancel(Target(observation.submission, [], [], {}))


def require_retry_inactive(observations, replaced):
    conflicting = [local for local in replaced if observations[local].state == "active"]
    finishing = observations["gwflow_complete"]
    if finishing.state == "active" and not finishing.pending_before_execution:
        conflicting.append("gwflow_complete")
    if conflicting:
        identities = (f"{local} ({observations[local].submission})" for local in conflicting)
        raise InspectionBlocker("activity_conflict", "Active dependent work blocks retry: " + ", ".join(identities))


@contextmanager
def submission_intent(store, attempt, local, dependencies, backend, name, outcome, *, waiting_for_completions=None):
    token = uuid4().hex
    fields = {**store.job_identity(attempt, local), "admission": token,
              "submission": submission_name(attempt["jobs"][local], token),
              "backend": backend_identity(backend, name), "dependencies": dependencies}
    fields["producers"] = attempt["producers"] if local == "gwflow_prepare" else {}
    if waiting_for_completions:
        fields["waiting_for_completions"] = waiting_for_completions
    archive = f"admissions/{token}/intent.json"
    outcome.submission = fields["submission"]
    try:
        with store.records(attempt).access(write=True):
            store.publish(attempt, archive, "submission-intent", **fields)
            store.publish(attempt, intent_path(attempt, local), "submission-intent", **fields)
            intent = read_intent(store, attempt, local)
        yield intent
    except BaseException:
        if not outcome.entered:
            with store.records(attempt).access(write=True):
                if not store.exists(attempt, archive):
                    store.publish(attempt, archive, "submission-intent", **fields)
                store.publish(attempt, f"admissions/{token}/rejected.json", "submission-rejected", **identity(fields))
        raise


class _AdmissionCall:
    """Distinguish proven non-admission from potentially accepted backend calls."""

    def __init__(self, backend, before_submit, accepted, outcome):
        self.backend = backend
        self.before_submit = before_submit
        self.accepted = accepted
        self.outcome = outcome

    @property
    def target_defaults(self):
        return self.backend.target_defaults

    @property
    def working_dir(self):
        return self.backend.working_dir

    def submit(self, target, dependencies):
        self.before_submit(dependencies)
        self.outcome.entered = True
        try:
            result = self.backend.submit(target, dependencies)
        except LocalSubmissionRejected:
            self.outcome.entered = False
            raise
        self.outcome.confirmed = True
        job_id = self.backend.get_tracked_id(target) if hasattr(self.backend, "get_tracked_id") else None
        self.outcome.job_id = job_id
        self.accepted(job_id)
        return result


def submit(store, attempt, intent, target, dependencies, backend, hashes, outcome, *, before_submit):
    call = _AdmissionCall(backend, before_submit, lambda job_id: acknowledge(store, attempt, intent, job_id), outcome)
    submit_backend(target, dependencies, call, hashes)
    job_id = backend.get_tracked_id(target) if hasattr(backend, "get_tracked_id") else None
    return JobObservation(outcome.local, "active", intent, job_id)
