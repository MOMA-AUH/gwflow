"""Render the Task log index and inspection commands."""

import json
import shlex

import click
from gwf.backends import BackendStatus

from gwflow.authoring.names import public_job_name


def _display_jobs(submissions, name, jobs, inspection_command, *, historical=False, details=False):
    indent = "    " if historical else "  "
    jobs = sorted(jobs, key=lambda item: item.state != "failed")
    for item in jobs:
        live = "; live state unavailable" if item.intent and item.backend_state == BackendStatus.UNKNOWN else ""
        state = ({BackendStatus.SUBMITTED: "queued", BackendStatus.RUNNING: "running"}.get(item.backend_state, item.state)
                 if item.state == "active" else item.state)
        if historical:
            state += " (historical)"
        identity = f"; submission {item.submission or 'not submitted'}" if details or historical else ""
        row = f"{indent}{public_job_name(name, item.local)}: {state}{identity}{live}"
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
        public = public_job_name(name, jobs[0].local)
        click.echo("  Read a job's logs (stdout, then stderr):")
        for options in ((), ("--stderr",)):
            click.echo("    " + shlex.join(inspection_command("logs", public, *options, "--no-pager")))


def display_index(submissions, name, attempt, jobs, declared, unavailable=None, history=(), *, inspection_command, details=False):
    context = "current attempt" if attempt else "no recorded work"
    if attempt and details:
        context += " " + attempt["attempt"]
    if not declared:
        context += "; no longer declared"
    click.echo(f"Task {name}: {context}")
    if unavailable:
        click.echo(f"  live state unavailable: {unavailable}")
    _display_jobs(submissions, name, jobs.values(), inspection_command, details=details)
    current = {item.submission for item in jobs.values()}
    for previous, previous_jobs in history:
        same_attempt = previous["attempt"] == attempt["attempt"]
        historical = [item for item in previous_jobs if not same_attempt or item.submission not in current]
        if historical or not same_attempt:
            context = "Historical submissions in current attempt" if same_attempt else "Historical attempt"
            click.echo(f"  {context} {previous['attempt']}:")
            _display_jobs(submissions, name, historical, inspection_command, historical=True, details=details)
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
