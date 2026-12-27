"""Decide which recorded work can be removed."""

from contextlib import nullcontext
from dataclasses import dataclass, field
from pathlib import Path

from gwf.backends.exceptions import BackendError
from gwf.exceptions import WorkflowError

from gwflow.planning.execution_scope import validated_declarations
from gwflow.planning.plan import TaskObservation
from gwflow.planning.selection import task_selection
from gwflow.storage import owned_files
from gwflow.submissions import activity_checks
from gwflow.submissions.observations import CleanupJobs, cleanup_scheduler


@dataclass
class CleanupInventory:
    """Keep the full recorded history available when inspecting a selected subtree."""

    tasks: dict[str, TaskObservation]
    current: dict[str, dict]
    history: dict[tuple[str, str], dict]

    @classmethod
    def for_workflow(cls, workflow, store):
        current = {}
        for name in sorted(set(store.recorded_task_names()) | workflow._tasks.keys()):
            if name in workflow._tasks:
                attempt = store.current(name, workflow._result_dirs.get(name))
                if attempt is not None:
                    current[name] = attempt
            elif not store.unselected_initialization(name):
                current[name] = store.recorded_current(name)
        declared, _ = validated_declarations(workflow, store, attempts=current.values())
        tasks = {name: TaskObservation(name, "recorded", "", structure, commands, current.get(name))
                 for name, (structure, commands) in declared.items()}
        history = {(a["task"], a["attempt"]): a for a in store.recorded_attempts(current=current)}
        return cls(tasks, current, history)

    def select(self, selectors, attempt_ids):
        if attempt_ids:
            unknown = set(attempt_ids) - {identifier for _, identifier in self.history}
            if unknown:
                raise WorkflowError("Unknown attempts for --attempt: " + ", ".join(sorted(unknown)))
            return set(), [a for (_, identifier), a in self.history.items() if identifier in attempt_ids]
        known = set(self.tasks) | {name for name, _ in self.history}
        selected = task_selection(known, selectors)
        if selected != known:
            prefixes = tuple(name + "/" for name in selected)
            selected.update(name for name in known - selected if name.startswith(prefixes))
        return selected, [a for (name, _), a in self.history.items() if name in selected]


@dataclass
class OutputObservation:
    path: Path
    action: str
    reason: str
    resume: str | None = None


@dataclass
class CleanupObservation:
    attempt: dict
    action: str
    reason: str
    directories: dict = field(default_factory=dict)
    explicit: bool = False
    paths_error: str = ""
    removed_paths: list[str] = field(default_factory=list)
    removing_path: str | None = None
    outputs: list[OutputObservation] = field(default_factory=list)

    @property
    def outcome(self):
        if self.action == "removed" and not self.removed_paths:
            return "already_removed"
        if self.action == "keep" and self.removed_paths:
            return "partial"
        return self.action


def observe(store, attempt, backend, ctx, *, explicit=False, inventory=None):
    observation = CleanupObservation(attempt, "keep", "incomplete computation or results", explicit=explicit)
    rechecking_deletion = inventory is None
    staging_checked = False

    def inspect_staging():
        try:
            observation.directories.update(store.staging_directories(attempt))
        except (WorkflowError, OSError) as error:
            observation.paths_error = str(error)
            return error

    try:
        store.validate_roots()
        if not explicit:
            name = attempt["task"]
            current = store.recorded_current(name) if rechecking_deletion else inventory.current[name]
            if current["attempt"] != attempt["attempt"]:
                observation.reason = "superseded attempt; default cleanup keeps older work"
                return observation
        connection = (nullcontext(backend) if backend is not None
                      else cleanup_scheduler(ctx, [CleanupJobs(attempt, include_history=True)]))
        with connection as scheduler:
            jobs = activity_checks.activity(store, attempt, scheduler, ctx)
        uncertain = [job.submission for job in jobs if job.state == "uncertain"]
        active = [job.submission for job in jobs if job.state == "active"]
        if uncertain:
            observation.action, observation.reason = "blocked", "unresolved submission: " + ", ".join(uncertain)
            return observation
        if active:
            if explicit:
                observation.action = "blocked"
            observation.reason = "active work: " + ", ".join(active)
            return observation
        if not explicit:
            try:
                completed = store.checking_cleanup(attempt).completed(attempt)
            except (WorkflowError, OSError):
                completed = False
            if not completed:
                observation.reason = "Completion or retained results are invalid; keep work for retry or repair"
                return observation
        if rechecking_deletion and owned_files.read_json(store.owner_path) != store.owner:
            raise WorkflowError("Managed ownership evidence changed during cleanup")
        with store.records(attempt).access(verify_attempt_files=rechecking_deletion):
            try:
                # The scheduler can block. Before deletion verify the exact
                # attempt again, including an explicitly selected older one.
                if rechecking_deletion and store.read(attempt, "attempt.json", "attempt") != attempt:
                    raise WorkflowError("Task attempt changed during cleanup")
                record = store.cleanup_record(attempt)
                observation.directories[str(store.workspace(attempt))] = store.workspace_identity(attempt)
            finally:
                # Even a refusal reports staging paths from this observation.
                staging_checked = True
                staging_error = inspect_staging()
        if staging_error is not None:
            raise staging_error
        for path, identity in observation.directories.items():
            if owned_files.exists(path) and not owned_files.same_directory(owned_files.identity(path), identity):
                raise WorkflowError(f"Disposable directory ownership changed: {path}")
        if record is not None and record["directories"] != observation.directories:
            raise WorkflowError("Cleanup ownership evidence changed")
        if record is not None and any(owned_files.exists(path) for path in record.get("removed_paths", [])):
            raise WorkflowError("Removed work was recreated; existing files are not adopted")
        if record is not None and record["state"] == "removed":
            if any(owned_files.exists(path) for path in observation.directories):
                raise WorkflowError("Removed work was recreated; existing files are not adopted")
            observation.action, observation.reason = "removed", "work already removed"
        else:
            observation.action = "eligible"
            observation.reason = ("explicitly selected inactive attempt" if explicit else
                                  "checked Completion and retained results; no active work")
    except (WorkflowError, BackendError, OSError) as error:
        observation.action, observation.reason = "blocked", str(error)
    finally:
        if not staging_checked:
            inspect_staging()
    return observation
