"""Select recorded log streams and write their original bytes."""

import shlex
import shutil
from contextlib import ExitStack, nullcontext

import click
from gwf.core import pass_context

from gwflow.attempts.store import Store
from gwflow.backends.factory import create_backend
from gwflow.backends.observation_deadline import observation_deadline
from gwflow.cli.options import command_hints
from gwflow.cli.workflow_loading import load_workflow
from gwflow.display.activity import activity
from gwflow.display.diagnostics import diagnostics_on_stderr, report_error
from gwflow.planning.selection import task_selection
from gwflow.reports.log_index import display_index
from gwflow.storage.submission_lock import submission_guard
from gwflow.submissions import observations as job_observations
from gwflow.submissions.log_lookup import LogIndex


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
    inspection_command = command_hints()
    with diagnostics_on_stderr() if no_pager else nullcontext():
        workflow = load_workflow(ctx)
    try:
        with submission_guard(ctx.working_dir, workflow.working_dir):
            store = Store.for_workflow(workflow)
            scheduler_dir = store.recorded_scheduler_directory(default=ctx.working_dir)
            index = LogIndex(store, workflow, scheduler_dir)
            if len(selectors) != 1 or selectors[0] not in index.jobs or selectors[0] in index.tasks:
                selected = task_selection(index.tasks, selectors)
                index.check_ambiguous_names(selected)
                if stderr:
                    raise click.UsageError("--stderr requires one exact individual job or submission name; Task indexes show both streams.")
                _show_tasks(ctx, workflow, index, selected, history, details, inspection_command)
                return
            target = selectors[0]
            owner, submission = index.individual_job(target, stderr, inspection_command)
            _check_stream_options(owner, target, details, history, stderr, no_pager, inspection_command)
            log_path = index.stream_path(target, owner, submission, stderr)
        # Release the guard before slow reads or paging.
        if no_pager:
            with open(log_path, "rb") as stream:
                shutil.copyfileobj(stream, click.get_binary_stream("stdout"))
        else:
            with open(log_path) as stream:
                contents = stream.read()
            click.echo_via_pager(contents)
    except OSError as error:
        raise click.ClickException(str(error)) from error


def _check_stream_options(owner, target, details, history, stderr, no_pager, inspection_command):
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


def _show_tasks(ctx, workflow, index, selected, history, details, inspection_command):
    store = index.store
    attempts = index.attempts
    recorded = [name for name in sorted(selected) if name in attempts]
    archived = [attempt for attempt in store.recorded_attempts() if attempt["task"] in selected] if history else []
    observations, historical, unavailable = _inspect_logs(store, ctx, recorded, attempts, archived)
    for name in sorted(selected):
        history_indexes = [(attempt, historical[attempt["attempt"]]) for attempt in archived if attempt["task"] == name]
        history_indexes.sort(key=lambda item: item[0]["attempt"] != attempts[name]["attempt"])
        display_index(index.submissions, name, attempts.get(name), observations.get(name, {}),
                       name in workflow._task_declarations, unavailable, history_indexes,
                       inspection_command=inspection_command, details=details)
    if not selected:
        click.echo("No Tasks selected")


def _inspect_logs(store, ctx, recorded, attempts, archived):
    if not recorded:
        return {}, {}, None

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
        return observations, historical, None
    except Exception as error:
        report_error(error, "Log inspection")
        # Disk evidence remains inspectable during a scheduler
        # outage. UNKNOWN observations never establish inactivity.
        unavailable = str(error)
        observations, historical = inspect(None)
        return observations, historical, unavailable
