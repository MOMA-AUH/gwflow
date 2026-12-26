"""Publish pending job intents and acknowledge backend acceptance."""

import os
import shlex
import sys
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass, field
from uuid import uuid4

from gwf import Target
from gwf.backends import BackendStatus
from gwf.core import Context
from gwf.exceptions import WorkflowError
from gwf.log_storage import get_log_paths
from gwf.scheduling import submit_backend

from gwflow.attempts.store import Store
from gwflow.attempts.submission_records import (
    identity, intent_path, read_intent, slurm_completion_failure, submission_name,
)
from gwflow.authoring.dependency_graph import predecessors
from gwflow.authoring.names import public_job_name
from gwflow.backends.local import LocalSubmissionRejected
from gwflow.backends.slurm import ManagedSlurmBackend, overrides_dependency
from gwflow.inspection import observation_cache
from gwflow.storage import owned_files
from gwflow.submissions import activity_checks, tracking
from gwflow.submissions.log_paths import check_log_alias
from gwflow.submissions.observations import (
    JobObservation,
    admitting_slurm,
    backend_identity,
    observe_intents,
    submission_observer,
)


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


def _slurm_completions(store, producers, ctx):
    """Observe all producer identities before a refusal can hide another failure."""
    jobs = [(attempt, job) for attempt, job in producers if job.intent["backend"] == {"name": "slurm"}]
    if not jobs:
        return {}
    slurm = admitting_slurm(ctx)
    # Recently acknowledged jobs may lack tracking. Conversely, a local
    # consumer can have only the Slurm tracking entry for an exact name.
    submissions = {job.submission: job.job_id if job.job_id is not None
                   else slurm.get_tracked_id(Target(job.submission, [], [], {})) for _, job in jobs}
    conflicts = slurm.ops.prepare_producer_observations(submissions)
    observations = {}
    for attempt, job in jobs:
        completion = observe_intents(store, attempt, slurm, "slurm", {job.local: job.intent},
                                     tolerate_state_errors=True, allow_missing_accounting=True)[job.local]
        observations[attempt["task"]] = completion
        if (completion.state in ("failed", "cancelled")
                and completion.backend_state in (BackendStatus.FAILED, BackendStatus.CANCELLED)):
            # A later absence from accounting cannot undo this refusal.
            store.publish(attempt, f"admissions/{completion.intent['admission']}/slurm-failure.json",
                          "slurm-completion-failure", **identity(completion.intent),
                          job_id=completion.job_id, state=completion.state)
    # Available evidence can disqualify producers during an accounting
    # outage. It must never authorize admission while a query has failed.
    if slurm.ops.query_error is not None:
        raise WorkflowError(f"Cannot verify producer Completion submissions: {slurm.ops.query_error}. Run again.")
    if conflicts:
        raise WorkflowError("Unresolved producer Completion submission under another Slurm ID: "
                            + ", ".join(sorted(conflicts)))
    return observations


def producer_dependency(store, attempt, original, backend, ctx, slurm_completions):
    """Return a freshly verified active dependency, or validate checked output."""
    completion = slurm_completions.get(attempt["task"], original)
    if completion.state == "active" and completion.intent["backend"]["name"] == "local":
        with submission_observer(backend, ctx) as observer:
            completion = observe_intents(store, attempt, observer, ctx.backend,
                                  {"gwflow_complete": completion.intent}, check_admitting_local=True)["gwflow_complete"]
    if original.state == "active" and completion.state == "active":
        if (completion.job_id is None or completion.job_id != original.job_id
                or completion.intent["backend"] != backend_identity(backend, ctx.backend)):
            raise WorkflowError(f"Unresolved producer Completion submission: {completion.submission}")
        return completion
    if completion.state != "complete":
        raise WorkflowError(f"Producer {attempt['task']} Completion submission {completion.submission} "
                            f"cannot satisfy its consumer: {completion.state}. Run again.")
    if not store.execution_ready(attempt):
        raise WorkflowError(f"Producer {attempt['task']} lacks checked Completion or required record compaction")


def acknowledge(store, attempt, intent, job_id):
    store.publish(attempt, f"admissions/{intent['admission']}/ack.json", "submission-ack",
                  **identity(intent), job_id=job_id)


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


def _job_options(workflow, declaration, local):
    if local == "gwflow_complete":
        return {**workflow.defaults, **workflow.completion_defaults}
    if local == "gwflow_prepare":
        return {**workflow.defaults, **workflow.preparation_defaults}
    return declaration.targets[local].options


def _managed_chain(workflow, task):
    # An override anywhere in the Task can sever the chain from preparation.
    if not task.pending or task.pending[0] != "gwflow_prepare":
        return False
    declaration = workflow._task_at(task.name)
    return not any(overrides_dependency(_job_options(workflow, declaration, local)) for local in task.pending)


def _job(store, attempt, local, workflow, intent):
    finishing = local == "gwflow_complete"
    preparing = local == "gwflow_prepare"
    computing = not (finishing or preparing)
    declaration = workflow._task_at(attempt["task"])
    command = [sys.executable, "-m", "gwflow.execution", str(store.owner_path),
               attempt["task"], attempt["attempt"], "finish" if finishing else "prepare" if preparing else "execute", intent["admission"]]
    if computing:
        command.append(local)
    options = _job_options(workflow, declaration, local)
    kwargs = {}
    if computing and declaration.targets[local].executor is not None:
        kwargs["executor"] = declaration.targets[local].executor
    elif workflow.executor is not None:
        kwargs["executor"] = workflow.executor
    # The backend must track the managed worker itself, not a shell that can
    # die on cancellation while its child continues publishing checked work.
    return Target(name=intent["submission"], inputs=[], outputs=[], options=dict(options),
                  working_dir=workflow.working_dir, spec="exec " + shlex.join(command), **kwargs)


def _log_aliases(working_dir, public_name, job_name):
    # Keep the scheduler-directory aliases for direct filesystem access.
    # Each workflow resolves CLI log requests from its own submission records.
    for alias_path, job_path in zip(get_log_paths(working_dir, public_name),
                                    get_log_paths(working_dir, job_name)):
        with owned_files.directory(alias_path.parent, create=True) as logs:
            check_log_alias(alias_path, public_name)
            if alias_path.is_symlink():
                os.unlink(alias_path.name, dir_fd=logs)
            os.symlink(os.path.relpath(job_path, alias_path.parent), alias_path.name, dir_fd=logs)
            owned_files.sync_directory(logs)


def _dependencies(attempt, local, observed):
    dependencies, references = [], []
    for previous in predecessors(attempt, local):
        item = observed[previous]
        references.append({"local": previous, **identity(item.intent)})
        if item.state != "complete":
            if item.job_id is None:
                raise WorkflowError(f"Unresolved dependency submission: {item.submission}")
            dependencies.append(Target(item.submission, [], [], {}))
    return dependencies, references


@dataclass
class Admission:
    """One dispatch session, including previously admitted producer jobs."""

    store: Store
    workflow: object
    ctx: Context
    backend: object
    hashes: object
    submitted: dict
    needed_roots: set
    finish_without_workspace: set
    strict_admission: bool
    fresh_ids: dict[str, JobObservation | None] = field(default_factory=dict, init=False)
    producer_json: OrderedDict = field(default_factory=OrderedDict, init=False)

    def _fresh_completion(self, job: JobObservation):
        """Require this dispatch's unambiguous Submission and Slurm ID."""
        return (job.state == "active" and isinstance(job.job_id, str) and job.submission is not None
                and self.fresh_ids.get(job.job_id) is job
                and isinstance(self.backend, ManagedSlurmBackend)
                and self.backend.get_tracked_id(Target(job.submission, [], [], {})) == job.job_id)

    def _still_acknowledged(self, consumer, name, job):
        """Check the selected producer, its history and its receipt together."""
        with self.store.observing_producer(consumer, name) as attempt:
            intent, earlier = activity_checks.submission_history(self.store, attempt)
            if earlier or intent is None or intent != job.intent:
                return False
            archive = f"admissions/{intent['admission']}"
            if self.store.exists(attempt, f"{archive}/slurm-failure.json"):
                failure = slurm_completion_failure(self.store, attempt, intent)
                if failure is not None:
                    raise WorkflowError(f"Producer {name} Completion submission {job.submission} "
                                        f"was {failure['state']}. Run again.")
            outcome = f"{archive}/outcome.json"
            if self.store.exists(attempt, outcome):
                result = self.store.read(attempt, outcome, "job-outcome", **identity(intent))
                if result is None or result.get("state") not in ("complete", "compacting"):
                    raise WorkflowError(f"Producer {name} Completion submission {job.submission} failed or has "
                                        "an unreadable outcome. Run again.")
            return self.store.read(attempt, f"{archive}/ack.json", "submission-ack",
                                   **identity(intent), job_id=job.job_id) is not None

    @observation_cache.planning_pass()
    def _producer_dependencies(self, attempt, fresh_chain):
        store, backend, ctx = self.store, self.backend, self.ctx
        completions = {}
        for name in attempt["producers"]:
            completion = self.submitted[name].get("gwflow_complete")
            if completion is None or completion.submission is None:
                raise WorkflowError(f"Producer {name} has no available Completion submission")
            completions[name] = completion

        if fresh_chain and all(map(self._fresh_completion, completions.values())):
            with observation_cache.planning_pass(decoded_json=self.producer_json):
                if all(self._still_acknowledged(attempt, name, job) for name, job in completions.items()):
                    return [Target(job.submission, [], [], {}) for job in completions.values()]

        producers = []
        for name, completion in completions.items():
            producer = store.producer_attempt(attempt, name)
            activity_checks.require_inactive_history(store, producer, backend, ctx, before_submit=True)
            producers.append((producer, completion))

        # Take the admission's live snapshot only after every history check.
        slurm_completions = _slurm_completions(store, producers, ctx)
        dependencies = []
        for producer, completion in producers:
            active = producer_dependency(store, producer, completion, backend, ctx, slurm_completions)
            if active is not None:
                tracking.restore_tracking(backend, ctx.backend, {producer["task"]: active})
                dependencies.append(Target(active.submission, [], [], {}))
        return dependencies

    def admit_task(self, task, attempt, outcomes):
        slurm = self.backend if isinstance(self.backend, ManagedSlurmBackend) and not self.strict_admission else None
        fresh_chain = slurm is not None and task.action == "fresh" and _managed_chain(self.workflow, task)
        waiting_for = {name: completion.submission for name in attempt["producers"]
                       if (completion := self.submitted[name].get("gwflow_complete")) and completion.state == "active"}
        for local in task.pending:
            job = self._admit(task, attempt, local, outcomes[task.name, local], waiting_for, fresh_chain)
            self.submitted[task.name][local] = job
            # submit() returns only after publishing the acknowledgement.
            # A previously tracked ID or repeated acknowledgement needs a
            # scheduler identity check. Never trust a chain through that ID.
            if slurm is not None:
                fresh_chain = (fresh_chain and job.job_id not in slurm.ops.tracked_ids
                               and job.job_id not in self.fresh_ids)
                self.fresh_ids[job.job_id] = job if fresh_chain else None

    def _admit(self, task, attempt, local, outcome, waiting_for, fresh_chain):
        def check_admission(dependencies):
            # A continuation can acquire an earlier Submission when its new intent is published.
            if task.action not in ("fresh", "initialize"):
                activity_checks.require_inactive_history(
                    self.store, attempt, self.backend, self.ctx, before_submit=True,
                    check_finisher=local != "gwflow_complete")
            producers = self._producer_dependencies(attempt, fresh_chain)
            if local == "gwflow_prepare" or "gwflow_prepare" not in task.pending:
                dependencies[:0] = producers
            self.store.require_submission_storage(
                attempt, needs_workspace=task.name not in self.finish_without_workspace)

        outcome.attempt = attempt["attempt"]
        try:
            self.store.validate_roots(required=self.needed_roots)
            dependencies, references = _dependencies(attempt, local, self.submitted[task.name])
            with submission_intent(self.store, attempt, local, references, self.backend, self.ctx.backend,
                                   outcome, waiting_for_completions=waiting_for) as intent:
                target = _job(self.store, attempt, local, self.workflow, intent)
                _log_aliases(self.ctx.working_dir, public_job_name(attempt["task"], local), target.name)
                return submit(self.store, attempt, intent, target, dependencies, self.backend, self.hashes,
                              outcome, before_submit=check_admission)
        except BaseException:
            outcome.failed = True
            raise
