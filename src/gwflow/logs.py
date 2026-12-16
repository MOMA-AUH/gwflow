"""Discover Task logs and read individual job streams without planning work."""

import json
import os.path
import shlex
import shutil
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass

import click
from gwf.log_storage import get_log_paths
from gwf.backends import BackendStatus
from gwf.core import pass_context

from gwflow.backends.factory import create_backend
from gwflow.display.activity import activity
from .diagnostics import diagnostics_on_stderr, report_error

from gwflow.attempts import submission_records
from gwflow.submissions import observations as job_observations
from gwflow.storage.submission_lock import submission_guard as _submission_guard
from ._frontend import load_workflow
from gwflow.backends.observation_deadline import observation_deadline
from gwflow.submissions.log_paths import submission_log_directory
from gwflow.attempts.store import Store
from .presentation import inspection_command
from gwflow.planning.selection import task_selection
from gwflow.authoring.workflow import lifecycle_jobs


@dataclass(frozen=True)
class _RecordedSubmission:
    task: str
    public: str
    name: str
    scheduler_dir: str

    def log_paths(self):
        return get_log_paths(self.scheduler_dir, self.name)


def _display_jobs(submissions, name, jobs, *, historical=False, details=False):
    indent = "    " if historical else "  "
    jobs = sorted(jobs, key=lambda item: item.state != "failed")
    for item in jobs:
        live = "; live state unavailable" if item.intent and item.backend_state == BackendStatus.UNKNOWN else ""
        state = ({BackendStatus.SUBMITTED: "queued", BackendStatus.RUNNING: "running"}.get(item.backend_state, item.state)
                 if item.state == "active" else item.state)
        if historical:
            state += " (historical)"
        identity = f"; submission {item.submission or 'not submitted'}" if details or historical else ""
        row = f"{indent}{name}__{item.local}: {state}{identity}{live}"
        streams = []
        paths = submissions[item.submission].log_paths() if item.submission else (None, None)
        for stream, path in zip(("stdout", "stderr"), paths):
            available = path is not None and path.is_file()
            streams.append((stream, path, available))
        if not details and not historical:
            click.echo(row + "; " + "; ".join(f"{stream}: {'available' if available else 'missing'}"
                                            for stream, _, available in streams))
            continue
        click.echo(row)
        if details and item.intent:
            click.echo(f"{indent}  Backend: " + json.dumps(item.intent["backend"], sort_keys=True))
        if details and item.job_id is not None:
            click.echo(f"{indent}  Backend job: {item.job_id}")
        for stream, path, available in streams:
            click.echo(f"{indent}  {stream}: {'available' if available else 'missing'}")
            if details and item.submission:
                click.echo(f"{indent}    Path: {path}")
            if available:
                options = ["--stderr"] if stream == "stderr" else []
                click.echo(indent + "    " + shlex.join(inspection_command("logs", item.submission, *options, "--no-pager")))
    if not historical and jobs:
        public = f"{name}__{jobs[0].local}"
        click.echo("  Read a job's logs (stdout, then stderr):")
        for options in ((), ("--stderr",)):
            click.echo("    " + shlex.join(inspection_command("logs", public, *options, "--no-pager")))


def _display_index(submissions, name, attempt, jobs, declared, unavailable=None, history=(), *, details=False):
    context = "current attempt" if attempt else "no recorded work"
    if attempt and details:
        context += " " + attempt["attempt"]
    if not declared:
        context += "; no longer declared"
    click.echo(f"Task {name}: {context}")
    if unavailable:
        click.echo(f"  live state unavailable: {unavailable}")
    _display_jobs(submissions, name, jobs.values(), details=details)
    current = {item.submission for item in jobs.values()}
    for previous, previous_jobs in history:
        same_attempt = previous["attempt"] == attempt["attempt"]
        historical = [item for item in previous_jobs if not same_attempt or item.submission not in current]
        if historical or not same_attempt:
            context = "Historical submissions in current attempt" if same_attempt else "Historical attempt"
            click.echo(f"  {context} {previous['attempt']}:")
            _display_jobs(submissions, name, historical, historical=True, details=details)
            if not historical:
                click.echo("    No recorded submissions")
    click.echo("  Public job names follow the current submission; exact submission names keep the same log after a retry.")
    if not details:
        options = ["--history"] if history else []
        click.echo("  Exact submissions, paths, and commands: " +
                   shlex.join(inspection_command("logs", name, *options, "--details")))
    if declared:
        click.echo("  Next action and reason: " + shlex.join(inspection_command("run", name, "--dry-run", "--details")))
    else:
        click.echo("  Restore this Task's declaration before using the run preview for its Next action and reason.")


def _job_names(store, workflow, scheduler_dir):
    declared = {f"{name}__{local}": name for name, task in workflow._task_declarations.items()
                for local in lifecycle_jobs(task.targets)}
    recorded = {}
    submissions = {}
    for attempt in store.recorded_attempts():
        owner = attempt["task"]
        for local in lifecycle_jobs(attempt["structure"]["targets"]):
            recorded.setdefault(f"{owner}__{local}", set()).add(owner)
        for intent in submission_records.recorded_intents(store, attempt):
            public = intent["job"].rsplit("__", 1)[0]
            directory = submission_log_directory(intent, scheduler_dir)
            submission = _RecordedSubmission(owner, public, intent["submission"], directory)
            submissions[submission.name] = submission
    return declared, recorded, submissions


def _individual_job(target, declared, recorded, submissions, scheduler_dir, stderr):
    if target in submissions:
        return submissions[target].task, target
    if target in declared:
        return declared[target], None

    # A removed public name can have several historical owners. Use a surviving
    # alias only when the selected store identifies its exact submission and job.
    directories = {item.scheduler_dir for item in submissions.values() if item.public == target}
    if len(directories) == 1:
        scheduler_dir, = directories
    path = get_log_paths(scheduler_dir, target)[stderr]
    try:
        previous = submissions.get(path.readlink().name.removesuffix(path.suffix))
    except OSError:
        previous = None
    if previous and previous.public == target and previous.scheduler_dir == scheduler_dir:
        return previous.task, previous.name
    owners = recorded[target]
    if len(owners) == 1:
        return next(iter(owners)), None
    history = shlex.join(inspection_command("logs", *sorted(owners), "--history", "--details"))
    raise click.UsageError(f"Ambiguous recorded public job {target!r}. Select an exact submission from {history}.")


@click.command()
@click.argument("selectors", nargs=-1)
@click.option("-e", "--stderr", is_flag=True)
@click.option("--no-pager", is_flag=True)
@click.option("--history", is_flag=True, help="Include earlier retry submissions and previous Task attempts.")
@click.option("--details", is_flag=True, help="Show full Task-index identities, paths, and exact-submission commands.")
@pass_context
def logs(ctx, selectors, stderr, no_pager, history, details):
    """Index current logs for Task names or quoted globs; omit selectors for all Tasks.

    One exact public job or submission name reads its individual log instead.
    Use --stderr only with an individual job; indexes show both streams.
    --history adds earlier submissions and attempts to Task indexes only.
    --details expands Task indexes with full identities, paths, and pinned commands.
    """
    with diagnostics_on_stderr() if no_pager else nullcontext():
        workflow = load_workflow(ctx)
    try:
        with _submission_guard(ctx.working_dir, workflow.working_dir):
            store = Store.for_workflow(workflow)
            scheduler_dir = store.recorded_scheduler_directory(default=ctx.working_dir)
            attempts = {attempt["task"]: attempt for attempt in store.recorded_tasks()}
            names = set(workflow._task_declarations) | set(attempts)
            declared, recorded_jobs, submissions = _job_names(store, workflow, scheduler_dir)
            job_names = declared.keys() | recorded_jobs.keys() | submissions.keys()
            if len(selectors) == 1 and selectors[0] in job_names and selectors[0] not in names:
                target = selectors[0]
                owner, submission = _individual_job(target, declared, recorded_jobs, submissions, scheduler_dir, stderr)
                if details:
                    options = ["--stderr"] if stderr else []
                    if no_pager:
                        options.append("--no-pager")
                    index_options = ["--history"] if history else []
                    index_command = shlex.join(inspection_command("logs", owner, *index_options, "--details"))
                    stream_command = shlex.join(inspection_command("logs", target, *options))
                    raise click.UsageError("--details requires a Task index, not an individual job or submission stream.\n"
                                           f"Use {index_command} for identities and paths.\n"
                                           f"Read the stream with {stream_command}")
                if history:
                    raise click.UsageError("--history requires a Task index, not an individual job or submission stream.")
                if target not in submissions:
                    attempt = attempts.get(owner)
                    local = target.removeprefix(owner + "__")
                    if attempt and local in attempt["jobs"]:
                        intent = submission_records.read_intent(store, attempt, local)
                        submission = intent["submission"] if intent else None
                if submission is None:
                    stream = "stderr" if stderr else "stdout"
                    raise click.ClickException(f"{stream} unavailable for {target!r}: no current submission.")
                # Pin the exact stream under the guard. Slow reads and display follow outside it.
                log_path = os.path.realpath(submissions[submission].log_paths()[stderr], strict=True)
            else:
                selected = task_selection(names, selectors)
                for name in sorted(selected & job_names):
                    if name in submissions:
                        kind = f"recorded submission in Task {submissions[name].task!r}"
                    elif name in declared:
                        kind = "declared public job"
                    else:
                        kind = "recorded public job in " + ", ".join(f"Task {owner!r}" for owner in sorted(recorded_jobs[name]))
                    raise click.UsageError(f"Ambiguous log name {name!r}: both a Task and a {kind}.")
                if stderr:
                    raise click.UsageError("--stderr requires one exact individual job or submission name; Task indexes show both streams.")
                observations = {}
                historical = {}
                unavailable = None
                recorded = [name for name in sorted(selected) if name in attempts]
                archived = [attempt for attempt in store.recorded_attempts() if attempt["task"] in selected] if history else []
                if recorded:
                    def inspect(backend):
                        current = {name: job_observations.observe(store, attempts[name], backend, ctx.backend) for name in recorded}
                        earlier = {attempt["attempt"]: job_observations.observe_submissions(store, attempt, backend, ctx.backend)
                                   for attempt in archived}
                        return current, earlier

                    try:
                        # Cancel the alarm before backend cleanup can save tracking.
                        with activity("Waiting for scheduler..."), ExitStack() as cleanup, observation_deadline():
                            backend = cleanup.enter_context(create_backend(ctx.backend, working_dir=ctx.working_dir, config=ctx.config))
                            observations, historical = inspect(backend)
                    except Exception as error:
                        report_error(error, "Log inspection")
                        # Disk evidence remains inspectable during a scheduler
                        # outage. UNKNOWN observations never establish inactivity.
                        unavailable = str(error)
                        observations, historical = inspect(None)
                for name in sorted(selected):
                    history_indexes = [(attempt, historical[attempt["attempt"]]) for attempt in archived if attempt["task"] == name]
                    history_indexes.sort(key=lambda item: item[0]["attempt"] != attempts[name]["attempt"])
                    _display_index(submissions, name, attempts.get(name), observations.get(name, {}),
                                   name in workflow._task_declarations, unavailable, history_indexes, details=details)
                if not selected:
                    click.echo("No Tasks selected")
                return
        if no_pager:
            with open(log_path, "rb") as stream:
                shutil.copyfileobj(stream, click.get_binary_stream("stdout"))
        else:
            with open(log_path) as stream:
                contents = stream.read()
            click.echo_via_pager(contents)
    except OSError as error:
        raise click.ClickException(str(error)) from error
