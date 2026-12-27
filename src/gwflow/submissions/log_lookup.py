"""Resolve Task, public job and exact submission names for log retrieval."""

import os
import shlex
from dataclasses import dataclass
from fnmatch import fnmatchcase

import click
from gwf.log_storage import get_log_paths

from gwflow.attempts import submission_records
from gwflow.authoring.names import local_job_name, public_job_name
from gwflow.authoring.workflow import lifecycle_jobs
from gwflow.submissions.log_paths import submission_log_directory


@dataclass(frozen=True)
class _RecordedSubmission:
    task: str
    public: str
    name: str
    scheduler_dir: str

    def log_paths(self):
        return get_log_paths(self.scheduler_dir, self.name)


class LogIndex:
    """Resolve all log selectors against one locked view of recorded attempts."""

    def __init__(self, store, workflow, scheduler_dir, *, history_selectors=None):
        self.store = store
        self.scheduler_dir = scheduler_dir
        self.attempts = {attempt["task"]: attempt for attempt in store.recorded_tasks()}
        self.tasks = set(workflow._tasks) | set(self.attempts)
        self.declared = workflow._job_owners
        self.recorded = {}
        self.submissions = {}
        # All names participate in ambiguity checks, but only requested Task
        # histories need the full attempts and intents for job observations.
        self.history = {name: [] for name in self.attempts if history_selectors is not None
                        and (not history_selectors or any(fnmatchcase(name, s) for s in history_selectors))}
        for attempt in store.iter_recorded_attempts(current=self.attempts):
            owner = attempt["task"]
            for local in lifecycle_jobs(attempt["structure"]["targets"]):
                self.recorded.setdefault(public_job_name(owner, local), set()).add(owner)
            intents = submission_records.recorded_intents(store, attempt)
            if owner in self.history:
                self.history[owner].append((attempt, intents))
            for intent in intents:
                public = submission_records.intent_public_name(intent)
                directory = submission_log_directory(intent, scheduler_dir)
                item = _RecordedSubmission(owner, public, intent["submission"], directory)
                self.submissions[item.name] = item
        self.jobs = self.declared.keys() | self.recorded.keys() | self.submissions.keys()

    def check_ambiguous_names(self, selected):
        for name in sorted(selected & self.jobs):
            if name in self.submissions:
                kind = f"recorded submission in Task {self.submissions[name].task!r}"
            elif name in self.declared:
                kind = "declared public job"
            else:
                kind = "recorded public job in " + ", ".join(f"Task {owner!r}" for owner in sorted(self.recorded[name]))
            raise click.UsageError(f"Ambiguous log name {name!r}: both a Task and a {kind}.")

    def individual_job(self, target, stderr, inspection_command):
        if target in self.submissions:
            return self.submissions[target].task, target
        if target in self.declared:
            return self.declared[target], None
        previous = self._recorded_alias(target, stderr)
        if previous:
            return previous.task, previous.name
        owners = self.recorded[target]
        if len(owners) == 1:
            return next(iter(owners)), None
        history = shlex.join(inspection_command("logs", *sorted(owners), "--history", "--details"))
        raise click.UsageError(f"Ambiguous recorded public job {target!r}. Select an exact submission from {history}.")

    def _recorded_alias(self, target, stderr):
        # A removed public job can have several historical owners. Verify the alias before using it.
        directories = {item.scheduler_dir for item in self.submissions.values() if item.public == target}
        directory = next(iter(directories)) if len(directories) == 1 else self.scheduler_dir
        path = get_log_paths(directory, target)[stderr]
        try:
            previous = self.submissions.get(path.readlink().name.removesuffix(path.suffix))
        except OSError:
            return None
        if previous and previous.public == target and previous.scheduler_dir == directory:
            return previous
        return None

    def stream_path(self, target, owner, submission, stderr):
        """Pin the exact file while the submission guard is still held."""
        if target not in self.submissions:
            attempt = self.attempts.get(owner)
            local = local_job_name(owner, target)
            if attempt and local in attempt["jobs"]:
                intent = submission_records.read_intent(self.store, attempt, local)
                submission = intent["submission"] if intent else None
        if submission is None:
            stream = "stderr" if stderr else "stdout"
            raise click.ClickException(f"{stream} unavailable for {target!r}: no current submission.")
        return os.path.realpath(self.submissions[submission].log_paths()[stderr], strict=True)
