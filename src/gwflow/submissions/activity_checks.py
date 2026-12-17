"""Protect retry, replacement and installation from active or uncertain jobs."""

from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path

from gwf.backends import BackendStatus
from gwf.conf import FileConfig
from gwf.core import Context
from gwf.exceptions import WorkflowError

from gwflow.attempts.submission_records import earlier_admission_tokens, read_intent, read_recovery
from gwflow.authoring.workflow import lifecycle_jobs
from gwflow.backends.factory import create_backend
from gwflow.backends.local import ManagedLocalOps
from gwflow.backends.slurm import ManagedSlurmOps
from gwflow.backends.slurm_observations import SlurmAccountingUnavailable
from gwflow.inspection import observation_cache
from gwflow.inspection.errors import InspectionBlocker
from gwflow.submissions.observations import (
    mark_unresolved_slurm_failures,
    observe,
    observe_for_plan,
    refresh_slurm_observations,
    submission_observer,
    superseded_activity,
    superseded_observations,
)


def require_inactive_history(store, attempt, backend, ctx, *, before_submit=False, check_finisher=False):
    """Protect an admission from earlier work and a still-selected dependent Completion."""
    with ExitStack() as resources:
        finisher = None
        if before_submit:
            resources.enter_context(observation_cache.planning_pass())
            with store.records(attempt).access():
                selected = {local: read_intent(store, attempt, local) for local in lifecycle_jobs(attempt["executions"])}
                finisher = selected["gwflow_complete"] if check_finisher else None
                if finisher is None and not earlier_admission_tokens(store, attempt, selected.values()):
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


@observation_cache.observation()
def replacement_observations(store, attempt, backend, ctx, *, for_recovery=False):
    ops = getattr(backend, "ops", None)
    selected_slurm = isinstance(ops, ManagedSlurmOps)
    jobs = observe(store, attempt, backend, ctx.backend, check_admitting_local=True,
                   allow_missing_accounting=True, for_recovery=for_recovery)
    earlier = superseded_observations(store, attempt, backend, ctx.backend, check_admitting_local=True,
                                       allow_missing_accounting=True, for_recovery=for_recovery)
    observations = list(jobs.values())
    if selected_slurm:
        error = ops.query_error
    else:
        ops, error = refresh_slurm_observations(store, attempt, observations, ctx, allow_missing_accounting=True)
        if earlier:
            earlier_ops, earlier_error = refresh_slurm_observations(store, attempt, earlier, ctx, historical=True,
                                                                    allow_missing_accounting=True)
            ops = ops or earlier_ops
            error = error or earlier_error
    # Superseding a Submission already required inactivity. Expired history
    # cannot undo that decision, but any new exact activity still protects it.
    observations.extend(item for item in earlier if not item.slurm_history_absent)
    mark_unresolved_slurm_failures(store, attempt, observations)
    return observations, ops, error


@observation_cache.observation()
def activity(store, attempt, backend, ctx, *, transition=None):
    observations, ops, error = replacement_observations(store, attempt, backend, ctx)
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


def replacement_attempts(store, attempt):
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
                     for producer in replacement_attempts(store, current)}
        if not protected:
            return consumers
    current = store.recorded_tasks() if attempts is None else attempts
    for selected in current:
        for attempt in replacement_attempts(store, selected):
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


def retry_activity(attempt, consumers):
    # A retry changes selected executions, but independent siblings can still
    # be running. require_retry_inactive checks the conflicting producer jobs.
    return ReplacementActivity([], consumers.get((attempt["task"], attempt["attempt"]), {}))


def replacement_activity(store, attempt, backend, ctx, consumers):
    """Observe the attempt and any previous results protected by initialization."""
    observed = ReplacementActivity([], {})
    for source in replacement_attempts(store, attempt):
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
    with observation_cache.planning_pass(), create_backend(name, directory, config) as backend:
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


def require_retry_inactive(observations, replaced):
    conflicting = [local for local in replaced if observations[local].state == "active"]
    finishing = observations["gwflow_complete"]
    if finishing.state == "active" and not finishing.pending_before_execution:
        conflicting.append("gwflow_complete")
    if conflicting:
        identities = (f"{local} ({observations[local].submission})" for local in conflicting)
        raise InspectionBlocker("activity_conflict", "Active dependent work blocks retry: " + ", ".join(identities))
