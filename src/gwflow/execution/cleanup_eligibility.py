"""Decide which recorded work can be removed."""

from contextlib import nullcontext
from dataclasses import dataclass, field

from gwf.backends.exceptions import BackendError
from gwf.exceptions import WorkflowError

from gwflow.backends.factory import create_backend
from gwflow.storage import owned_files
from gwflow.submissions import activity_checks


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

    @property
    def outcome(self):
        if self.action == "removed" and not self.removed_paths:
            return "already_removed"
        if self.action == "keep" and self.removed_paths:
            return "partial"
        return self.action


def observe(store, attempt, backend, ctx, *, explicit=False):
    observation = CleanupObservation(attempt, "keep", "incomplete computation or results", explicit=explicit)
    try:
        store.validate_roots()
        if not explicit and store.recorded_current(attempt["task"])["attempt"] != attempt["attempt"]:
            observation.reason = "superseded attempt; default cleanup keeps older work"
            return observation
        connection = (nullcontext(backend) if backend is not None
                      else create_backend(ctx.backend, ctx.working_dir, ctx.config))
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
                completed = store.completed(attempt)
            except (WorkflowError, OSError):
                completed = False
            if not completed:
                observation.reason = "Completion or retained results are invalid; keep work for retry or repair"
                return observation
        record = store.cleanup_record(attempt)
        workspace = store.workspace(attempt)
        identity = store.workspace_identity(attempt)
        observation.directories[str(workspace)] = identity
        observation.directories.update(store.staging_directories(attempt))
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
        if observation.action in ("keep", "blocked"):
            try:
                observation.directories.update(store.staging_directories(attempt))
            except (WorkflowError, OSError) as error:
                observation.paths_error = str(error)
    return observation
