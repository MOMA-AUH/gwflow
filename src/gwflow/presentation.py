"""Task reports derived from observations and outcomes, without backend access."""

from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
import os
import shlex
import sys
import textwrap

import click
from gwf.backends import BackendStatus
from rich import box
from rich.console import Console, Group
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from .inspection import blockage_line, condition, task_details
from .activity import activity, live_report
from .lifecycle import TaskObservation, ordered_targets, producer_names
from .workflow import lifecycle_jobs
from .terminal import supports_decoration, supports_unicode


STATES = ("pending", "queued", "preparing", "running", "finishing", "reusable",
          "repairable", "deferred", "failed", "canceled", "blocked")
ACTIVE = ("preparing", "running", "finishing")
ATTENTION = ("blocked", "failed", "canceled")
DIAGNOSTIC_JOBS = ("failed", "canceled", "running", "queued")
NEXT_ACTIONS = {
    "fresh": "Run", "initialize": "Run", "continue": "Continue",
    "retry": "Retry", "compact": "Finish", "prepare": "Retry", "transfer": "Finish", "repair": "Repair",
    "reuse": "Reuse", "active": "Wait", "deferred": "Defer", "blocked": "Blocked",
}


@dataclass
class TaskRow:
    task: TaskObservation
    state: str
    completed: int | None
    total: int
    detail: str
    jobs: dict[str, str]

    @property
    def progress(self):
        return f"{'?' if self.completed is None else self.completed}/{self.total}"


@dataclass
class TaskGroup:
    prefix: str
    factory: str
    label: str
    members: list[str]

    @property
    def qualified(self):
        return f"{self.prefix}@{self.factory}"


def task_groups(workflow, plan=None):
    """Resolve labels and group order from the entire current declaration."""
    groups = {}
    names = (task.name for task in task_order(workflow, plan)) if plan is not None else workflow._task_declarations
    for name in names:
        naming = workflow._task_naming[name]
        key = naming.factory, naming.prefix
        if key not in groups:
            groups[key] = TaskGroup(naming.prefix, naming.factory, naming.prefix, [])
        groups[key].members.append(name)
    prefixes = Counter(group.prefix for group in groups.values())
    for group in groups.values():
        if prefixes[group.prefix] > 1:
            group.label = group.qualified
    return list(groups.values())


def task_order(workflow, plan):
    """Choose the earliest declared eligible Task at each dependency step."""
    planned = {task.name: task for task in plan.tasks}
    remaining = {name: planned[name] for name in workflow._task_declarations if name in planned}
    while remaining:
        name = next(name for name, task in remaining.items()
                    if not set(producer_names(task.structure)).intersection(remaining))
        yield remaining.pop(name)


def progress_bar(completed, total, width=14):
    """Render counted progress consistently in interactive and static reports."""
    bar = Text("[", style="#808080 not dim not bold")
    if completed is None:
        bar.append("/" * width, "yellow not dim")
    else:
        filled = int(width * completed / total) if total else 0
        bar.append("❯" * filled, "green not dim")
        bar.append("›" * (width - filled))
    bar.append("]")
    return bar


def progress_display(completed, total, width=14, *, fraction_width=0):
    fraction = f"{'?' if completed is None else completed}/{total}"
    text = Text(fraction.rjust(fraction_width) + " ", style="default not dim not bold")
    text.append_text(progress_bar(completed, total, width))
    return text


def submission_state(item):
    """Name the captured submission assessment independently of Task progress."""
    if item.state == "active":
        return "queued" if item.backend_state == BackendStatus.SUBMITTED else "running"
    return {"complete": "completed", "cancelled": "canceled", "uncertain": "unknown"}.get(item.state, item.state)


def observed_job_state(task, local):
    """Describe the captured job before applying Task repetition requirements."""
    item = task.submissions.get(local)
    if task.action == "reuse":
        return "completed"
    if item is None:
        return "pending" if task.observations_available else "unknown"
    return submission_state(item)


def job_states(task):
    states = {}
    for local in lifecycle_jobs(ordered_targets(task.structure)):
        state = observed_job_state(task, local)
        if task.restart_required and task.action != "reuse" and state not in {"queued", "running"}:
            state = "pending"
        if state == "completed" and local in task.repeated_jobs:
            state = "pending"
        states[local] = state
    return states


def task_row(task):
    jobs = job_states(task)
    counts = Counter(jobs.values())
    # A declaration edit can remove a job that is still protecting the old
    # attempt. Its activity belongs in Detail, outside the new denominator.
    for local, item in task.submissions.items():
        if local not in jobs and item.state == "active":
            counts["queued" if item.backend_state == BackendStatus.SUBMITTED else "running"] += 1
    if task.action == "blocked":
        state = "blocked"
    elif task.action == "reuse":
        state = "reusable"
    elif counts["failed"]:
        state = "failed"
    elif counts["canceled"]:
        state = "canceled"
    elif jobs["gwflow_prepare"] == "running":
        state = "preparing"
    elif jobs["gwflow_complete"] == "running":
        state = "finishing"
    elif counts["running"]:
        state = "running"
    elif counts["queued"]:
        state = "queued"
    else:
        state = {"repair": "repairable", "deferred": "deferred"}.get(task.action, "pending")
    completed = counts["completed"]
    if not task.restart_required and task.action != "reuse" and (
            not task.observations_available or counts["unknown"]):
        completed = None
    detail = []
    if task.action == "blocked":
        detail.append(blocking_detail(task.reason))
    elif task.action == "reuse":
        detail.append("work present" if task.work_present else "work cleaned")
    elif task.action == "repair":
        detail.append("retained results need repair")
    elif task.action == "compact":
        detail.append("record compaction unfinished; retry with gwflow run")
    elif task.action == "transfer":
        detail.append("results transfer needs recovery")
    if task.action == "deferred":
        detail.append(required_followup(task))
    if task.restart_required and task.attempt:
        detail.append("fresh attempt required")
    if task.action in ("retry", "prepare"):
        detail.append("retry available")
    detail.extend(job_diagnostics(counts, state))
    if completed is None:
        if not task.observations_available:
            detail.append("progress not assessed: " + (blocking_reason(task.reason) or task.reason))
        else:
            detail.append("progress unavailable: unresolved submission")
    return TaskRow(task, state, completed, len(jobs), "; ".join(detail), jobs)


def format_reason(reason):
    """Use sentence case without changing embedded identifiers or paths."""
    return reason[:1].upper() + reason[1:]


def blocking_reason(reason):
    if reason.startswith("Target ") and ": image unavailable for " in reason:
        return "image unavailable"
    for fragment, concise in (
        ("unresolved submission:", "submission outcome unknown"),
        ("Active consumers block replacement:", "active consumers block replacement"),
        ("Unresolved or active work blocks replacement:", "active work blocks replacement"),
        ("Active dependent work blocks retry:", "active dependent jobs block retry"),
        ("Inputs unavailable;", "external input unavailable"),
        ("Missing external input:", "missing external input"),
    ):
        if reason.lower().startswith(fragment.lower()):
            return concise
    return None


def blocking_detail(reason):
    concise = blocking_reason(reason)
    if concise:
        return concise
    selectors = click.get_current_context().params.get("selectors", ())
    command = inspection_command("run", "--dry-run", "--details", *selectors)
    return "validation prevents proceeding; see " + shlex.join(command)


def inspection_command(*arguments):
    """Build an executable inspection hint in the current CLI context."""
    context = click.get_current_context()
    root = context.find_root()
    command = ["gwflow"]
    for name, option in (("file", "--file"), ("backend", "--backend"), ("verbose", "--verbose")):
        if root.get_parameter_source(name) == click.core.ParameterSource.COMMANDLINE:
            command.extend((option, str(root.params[name])))
    command.extend(arguments)
    if context.params.get("plain") and arguments[0] in ("run", "status"):
        command.append("--plain")
    return command


def job_diagnostics(counts, state):
    for label in DIAGNOSTIC_JOBS:
        count = counts[label]
        if count:
            description = "still running" if label == "running" and state in ATTENTION else label
            yield f"{count} job{'s' if count != 1 else ''} {description}"


def needs_later_finish(task):
    finishing = task.submissions.get("gwflow_complete")
    return task.action == "retry" and finishing is not None and finishing.state == "active"


def required_followup(task):
    if task.action == "deferred":
        return "run again after upstream result recovery"
    if needs_later_finish(task):
        return "run again after the queued completion job settles"
    return None


def plan_reason(task):
    """Keep the treatment legible; full planner diagnostics remain in details."""
    if task.action == "blocked":
        concise = blocking_reason(task.reason)
        if concise == "image unavailable":
            return "image unavailable; check image access"
        if concise:
            return concise + "; resolve before proceeding"
        return "validation prevents proceeding; see --details"
    if task.action == "fresh":
        return task.reason.split(";", 1)[0].split(":", 1)[0] + "; fresh attempt required"
    if task.action == "retry":
        reason = "repeat failed, canceled, or invalid jobs; retain valid completed work"
        if needs_later_finish(task):
            reason += "; " + required_followup(task)
        return reason
    return {
        "initialize": "resume selected initialization before computation",
        "continue": "submit remaining jobs without repeating admitted work",
        "prepare": "preparation interrupted; restart in the same attempt",
        "repair": "retained results missing or changed; restore from valid work",
        "deferred": required_followup(task),
        "active": "jobs queued or running; no new submission needed now",
    }.get(task.action, task.reason)


def summary(rows, total):
    counts = Counter(row.state for row in rows)
    return f"{len(rows)} of {total} Tasks selected" + (
        "\n" + ", ".join(f"{value} {state}" for state, value in counts.items()) if counts else "")


def overview_counts(rows):
    return Counter("active" if row.state in ACTIVE else row.state for row in rows)


def observed_jobs(task):
    """Count observations, including removed jobs, independently of progress."""
    counts = Counter()
    for item in task.submissions.values():
        if item.state == "active":
            counts["queued" if item.backend_state == BackendStatus.SUBMITTED else "running"] += 1
        elif item.state in ("failed", "cancelled"):
            counts["canceled" if item.state == "cancelled" else "failed"] += 1
    incomplete = not task.observations_available or any(
        item.state == "uncertain" for item in task.submissions.values())
    return counts, incomplete


def selected_rows(workflow, plan, *, names=None, statuses=()):
    rows = []
    for task in task_order(workflow, plan):
        if names is not None and task.name not in names:
            continue
        row = task_row(task)
        if not statuses or row.state in statuses:
            rows.append(row)
    return rows


_VISUALS = {
    "pending": ("○", "magenta"), "queued": ("◷", "cyan"),
    "preparing": ("↻", "blue"), "running": ("▶", "blue"), "finishing": ("↗", "blue"),
    "active": ("▶", "blue"),
    "reusable": ("✓", "green"), "completed": ("✓", "green"),
    "repairable": ("◇", "yellow"), "deferred": ("…", "yellow"),
    "failed": ("✗", "bold red"), "canceled": ("⊘", "red"),
    "blocked": ("!", "bold yellow"), "unknown": ("?", "yellow"),
}
_LIFECYCLE_NAMES = {"gwflow_prepare": "[preparation]", "gwflow_complete": "[completion]"}


class Report:
    """Print a static snapshot; terminal controls never change observations."""

    def __init__(self, store, *, plain=False):
        self.store = store
        stream = sys.stdout
        self.terminal = stream.isatty()
        self.unicode = supports_unicode(stream)
        self.plain = plain or not supports_decoration(stream)
        no_color = bool(os.environ.get("NO_COLOR"))
        self.console = Console(file=stream, force_terminal=self.terminal and not self.plain,
                               color_system=None if self.plain or no_color else "auto",
                               no_color=self.plain or no_color, markup=False, highlight=False)

    def text(self, value, *, style=""):
        return Text(value, style=style, no_wrap=False, overflow="fold")

    def line(self, value, *, style=""):
        if not self.terminal:
            click.echo(value, color=False)
        else:
            if not self.unicode:
                value = value.encode(self.console.encoding, errors="backslashreplace").decode(self.console.encoding)
            self.console.print(self.text(value, style=style if not self.plain else ""))

    def notice(self, message):
        if self.plain:
            self.line(message)
        else:
            self.console.print(Panel(self.text(message), border_style="yellow", title="Notice"))

    def status_line(self, value, *, style=""):
        """Wrap prose at whitespace; leave identifiers intact for the terminal."""
        if isinstance(value, Text):
            if not self.plain:
                self.console.print(value, style=style)
                return
            value = value.plain
        if not self.terminal:
            click.echo(value, color=False)
            return
        for paragraph in value.split("\n"):
            indent = paragraph[:len(paragraph) - len(paragraph.lstrip())]
            lines = textwrap.wrap(paragraph, width=self.console.width, subsequent_indent=indent,
                                  break_long_words=False, break_on_hyphens=False) or [""]
            rendered = "\n".join(lines)
            if not self.unicode:
                rendered = rendered.encode(self.console.encoding, errors="backslashreplace").decode(self.console.encoding)
            self.console.print(Text(rendered, style=style if not self.plain else ""), soft_wrap=True)

    def state(self, name):
        symbol, style = _VISUALS[name]
        return Text(f"{symbol} {name}", style=style, no_wrap=True)

    def progress(self, completed, total):
        fraction = f"{'?' if completed is None else completed}/{total}"
        if self.plain:
            return Text(fraction)
        width = max(3, min(18, self.console.width - len(fraction) - 22))
        return progress_display(completed, total, width)

    def _state_counts(self, counts):
        labels = []
        for state, count in counts.items():
            label = f"{count} {state}"
            if self.plain:
                labels.append(Text(label))
            else:
                symbol, style = _VISUALS[state]
                labels.append(Text(f"{symbol} {label}", style=style))
        return Text(", ").join(labels)

    def overview(self, groups, rows, total, *, matching=None):
        def render(text):
            if self.plain:
                self.status_line(text.plain)
            else:
                self.console.print(text)

        self.status_line(f"{len(rows)} of {total} Tasks selected", style="bold cyan")
        if matching is not None:
            self.status_line(f"Showing {len(matching)} of {len(rows)} selected Tasks")
        counts = overview_counts(rows)
        render(self._state_counts(counts))
        selected = {row.task.name: row for row in rows}
        visible = [(group, [selected[name] for name in group.members if name in selected]) for group in groups]
        visible = [(group, members) for group, members in visible if members and (
            matching is None or any(row.task.name in matching for row in members))]
        if not visible:
            self.status_line("No Tasks match the filter." if rows else "No Tasks selected.")
            return
        width = max(5, *(Text(group.label).cell_len for group, _ in visible))
        self.status_line("")
        entries = []
        for group, members in visible:
            counts = overview_counts(members)
            fraction = self.progress(counts['reusable'], len(members))
            if not self.plain:
                symbol, style = _VISUALS["reusable"]
                fraction = Text(f"{symbol} ", style=style) + fraction
            other = self._state_counts({state: count for state, count in counts.items() if state != "reusable"})
            if matching is not None:
                count = sum(row.task.name in matching for row in members)
                if other.plain:
                    other += Text("; ")
                other += Text(f"{count} Task{'s match' if count != 1 else ' matches'} the filter")
            entries.append((group.label, fraction, other))
        fraction_width = max(8, *(fraction.cell_len for _, fraction, _ in entries))
        heading = f"{'Group':<{width}}  {'Reusable':>{fraction_width}}  Other states"
        lines = []
        for label, fraction, other in entries:
            line = Text(label + " " * (width - Text(label).cell_len + 2 + fraction_width - fraction.cell_len))
            line += fraction
            if other.plain:
                line += Text("  ") + other
            lines.append(line)
        if not self.terminal or max(Text(heading).cell_len, *(line.cell_len for line in lines)) <= self.console.width:
            self.status_line(heading, style="bold")
            for line in lines:
                render(line)
        else:
            for index, (label, fraction, other) in enumerate(entries):
                if index:
                    self.status_line("")
                self.status_line(label, style="bold")
                render(Text("  Reusable: ") + fraction)
                if other.plain:
                    render(Text("  Other states: ") + other)

    def attention(self, rows, command):
        categories = [(state, [row for row in rows if row.state == state])
                      for state in ATTENTION]
        if not any(members for _, members in categories):
            return
        self.status_line("\nNeeds attention", style="bold yellow")
        for state, members in categories:
            if not members:
                continue
            observations = [(row, *observed_jobs(row.task)) for row in members]
            counts = Counter()
            for _, jobs, _ in observations:
                counts.update(jobs)
            incomplete = sum(unavailable for _, _, unavailable in observations)
            count = len(members)
            heading = f"{state.title()}: {count} Task{'s' if count != 1 else ''}"
            if count > 5:
                heading += f" (5 shown, {count - 5} omitted)"
            self.status_line(heading)
            if counts:
                self.status_line("  Jobs: " + ", ".join(f"{counts[label]} {label}" for label in DIAGNOSTIC_JOBS if counts[label]))
            if incomplete:
                self.status_line(f"  Observations incomplete for {incomplete} Task{'s' if incomplete != 1 else ''}; "
                          "job totals include only available observations.")
            for row, jobs, unavailable in observations[:5]:
                detail = []
                if state == "blocked":
                    detail.append(blocking_detail(row.task.reason))
                if row.task.action == "compact":
                    detail.append(row.task.reason)
                detail.extend(job_diagnostics(jobs, state))
                if unavailable:
                    detail.append("observations incomplete")
                if row.completed is None:
                    detail.append("progress unavailable")
                description = "; ".join(detail)
                line = f"  {row.task.name}  {description}"
                if self.terminal and Text(line).cell_len > self.console.width:
                    self.status_line("  " + row.task.name)
                    self.status_line("    " + description)
                else:
                    self.status_line(line)
            self.status_line(f"\nAll {state} Tasks:")
            # Let the terminal wrap visually without inserting breaks into a
            # command that users can copy and execute.
            click.echo("  " + shlex.join([*command, "--status", state]), color=False)
            self.status_line("")

    def workflow_notices(self, tasks, rows, *, include_reasons=False):
        tasks = list(tasks)
        blocked = [task for task in tasks if task.action == "blocked"]
        followups = [(task, reminder) for task in tasks if (reminder := required_followup(task))]
        if not blocked and not followups:
            return
        selected = {row.task.name for row in rows}

        def label(task):
            return task.name + (" (outside selection)" if task.name not in selected else "")

        self.status_line("")
        self.status_line("Workflow notices", style="bold yellow")
        if blocked:
            self.status_line("  Workflow blocked — no new jobs will be submitted. Blocked Tasks:")
            for task in blocked:
                line = "    " + label(task)
                if self.terminal and task.name not in selected and Text(line).cell_len > self.console.width:
                    self.status_line("    " + task.name)
                    self.status_line("      (outside selection)")
                else:
                    self.status_line(line)
                if include_reasons or task.name not in selected:
                    self.status_line("      " + blocking_detail(task.reason))
            self.status_line("  Already active jobs may still be running.")
        for task, reminder in followups:
            line = f"  Task {label(task)}: {reminder}"
            if self.terminal and Text(line).cell_len > self.console.width:
                self.status_line("  Task " + task.name + (":" if task.name in selected else ""))
                if task.name not in selected:
                    self.status_line("    (outside selection):")
                self.status_line("    " + reminder)
            else:
                self.status_line(line)

        self.recovery_notices(tasks)

    def recovery_notices(self, tasks):
        affected = {}
        for task in tasks:
            own = [*task.submissions.values(), *task.replacement_submissions]
            for name, jobs in [(task.name, own), *task.consumers.items()]:
                unresolved = [item.submission for item in jobs if item.state == "uncertain"]
                if unresolved:
                    affected.setdefault(name, []).extend(unresolved)
        for name, submissions in affected.items():
            self.status_line(f"Task {name}: unresolved submissions:", style="bold yellow")
            for submission in dict.fromkeys(submissions):
                self.status_line("  " + submission)
        if not affected:
            return
        self.status_line("Investigate the scheduler and job logs. Establish whole-Task inactivity, including "
                         "computation, preparation, and completion jobs; cancellation requests alone are insufficient.")
        self.status_line("Only then assert inactivity for each Task with:")
        for name in affected:
            click.echo("  " + shlex.join(inspection_command("recover", name)), color=False)
        self.status_line("Recovery records your assertion; it submits no jobs and does not establish success.")

    def recovery(self, name, attempt, outcomes, *, declared=True, unavailable=None, interrupted=False):
        resolved = [item for item in outcomes if item.confirmed]
        self.status_line(f"Task {name}", style="bold cyan")
        if resolved or interrupted:
            self.status_line(f"  Resolved {len(resolved)} submission{'s' if len(resolved) != 1 else ''}.")
        else:
            self.status_line("  No unresolved submissions.")
        self.status_line("  Whole-Task inactivity asserted by the operator.")
        self.status_line(f"  Attempt: {attempt['attempt'] if attempt else 'no recorded attempt'}")
        for item in outcomes:
            label = "Resolved submission" if item.confirmed else "Resolution unconfirmed:"
            self.status_line(f"  {label} {item.submission}")
        if interrupted:
            self.status_line("  Recovery interrupted; remaining resolutions were not confirmed by this invocation.")
        if unavailable:
            self.status_line(f"  Backend observations unavailable: {unavailable}; relying on the whole-Task inactivity assertion.")
        self.status_line("  No jobs submitted or canceled.")
        self.status_line("  Recovery does not establish successful computation.")
        if interrupted:
            self.status_line("Investigate the error and establish whole-Task inactivity before repeating recovery.")
        elif declared:
            self.status_line("Next: inspect the execution plan")
            click.echo("  " + shlex.join(inspection_command("run", name, "--dry-run")), color=False)
        else:
            self.status_line("Restore this Task's declaration before using the run preview or ordinary run.")

    def cleanup(self, observations, names, *, delete=False, interrupted=False):
        labels = {"eligible": "Eligible", "removed": "Removed", "already_removed": "Already removed",
                  "keep": "Kept", "blocked": "Blocked", "failed": "Failed", "partial": "Partly removed",
                  "not_processed": "Not processed", "unassessed": "Not assessed"}
        counts = Counter(item.outcome for item in observations)
        summary = ", ".join(f"{counts[action]} {labels[action].lower()}"
                            for action in labels if counts[action]) or "no recorded attempts"
        removed = any(item.removed_paths for item in observations)
        incomplete = any(item.outcome in ("failed", "blocked", "partial", "not_processed", "unassessed") for item in observations)
        heading = ("Partial cleanup" if delete and removed and incomplete else
                   "Cleanup interrupted" if interrupted else "Cleanup outcomes" if delete else "Cleanup preview")
        self.status_line(heading + " — " + summary, style="bold cyan")
        if not delete:
            self.status_line("No files removed. Use --delete to remove eligible work.")
        elif not removed and not any(item.removing_path for item in observations):
            self.status_line("No files removed.")
        if any(item.explicit for item in observations):
            self.status_line("Explicit-attempt cleanup discards successful intermediate progress, diagnostics within work, "
                             "and repair sources; incomplete computation will need a fresh attempt. "
                             "Retained results and logs are preserved.")
        for name in sorted(set(names) | {item.attempt["task"] for item in observations}):
            attempts = [item for item in observations if item.attempt["task"] == name]
            if not attempts:
                self.status_line(f"Task {name}: no recorded work")
                continue
            self.status_line(f"Task {name}", style="bold")
            for item in attempts:
                attempt = item.attempt
                workspace = self.store.workspace(attempt)
                self.status_line(f"  {labels[item.outcome]} — {item.reason}")
                self.status_line(f"    Attempt: {attempt['attempt']}")
                self.status_line(f"    Workspace: {workspace}")
                self.status_line(f"    Staging group: {self.store.locations['staging'] / attempt['attempt']}")
                for path in item.directories:
                    if path != str(workspace):
                        self.status_line(f"    Staging: {path}")
                if item.paths_error:
                    self.status_line(f"    Staging paths unavailable: {item.paths_error}")
                for path in item.removed_paths:
                    self.status_line(f"    Known removed: {path}")
                if item.removing_path:
                    self.status_line(f"    Removal outcome unconfirmed: {item.removing_path}; may be partly removed")
                if item.outcome in ("failed", "partial", "blocked") and (item.removed_paths or item.removing_path):
                    for path in item.directories:
                        if path not in item.removed_paths and path != item.removing_path:
                            self.status_line(f"    Not confirmed removed here: {path}")

    def cancellations(self, name, attempt, outcomes, *, removed="", details=False, interrupted=False, total=None):
        descriptions = {
            "foreign_active": "Active on the admitting Slurm backend. Select it with '-b slurm' before 'cancel'.",
            "recorded_success": "Recorded successful work; live state unavailable.",
            "recorded_failure": "Recorded failure; live state unavailable.",
            "recorded_cancellation": "Recorded cancellation. Current inactivity is unverified.",
            "not_admitted": "Not admitted",
            "preview": "Would request cancellation",
            "unconfirmed": "Request outcome unconfirmed",
            "requested": "Cancellation requested; job may still be stopping",
        }
        counts = Counter((item.state, item.observation.backend_state if item.state == "inactive" else None)
                         for item in outcomes)
        idle = all(item.state in ("inactive", "recorded_success", "recorded_failure", "not_admitted")
                   for item in outcomes)
        heading = ("Cancellation interrupted" if interrupted else
                   "No admitted work to cancel" if idle else "Cancellation outcomes")
        self.status_line(f"Task {name}: {heading}{removed}", style="bold cyan")
        for (state, backend_state), count in counts.items():
            suffix = "s" if count != 1 else ""
            if state == "inactive":
                prefix = "All " if len(counts) == 1 else ""
                self.status_line(f"  {prefix}{count} job{suffix} confirmed inactive ({backend_state.name.lower()})")
            elif state == "requested":
                self.status_line(f"  {count} cancellation request{suffix} accepted; jobs may still be stopping")
            elif state == "preview":
                self.status_line(f"  Would send {count} cancellation request{suffix}; no requests sent")
            elif state == "unconfirmed":
                self.status_line(f"  {count} request outcome{suffix} unconfirmed")
            elif state == "unresolved":
                self.status_line(f"  {count} unresolved job identit{'ies' if count != 1 else 'y'}; no request")
            elif state == "failed":
                self.status_line(f"  {count} failed cancellation request{suffix}")
            else:
                description = descriptions[state]
                self.status_line(f"  {count} job{suffix}: {description[0].lower() + description[1:]}")
        if interrupted:
            remaining = total - len(outcomes) if total is not None else None
            self.status_line(f"  {remaining} jobs not processed" if remaining is not None else
                             "  Submission enumeration incomplete; remaining jobs unknown")
            self.status_line("  Already accepted requests were not rolled back; jobs may still be stopping.")
        if attempt is not None and (details or any(item.diagnostic for item in outcomes)):
            self.status_line(f"  Attempt: {attempt['attempt']}")
        for item in outcomes:
            receipt = item.state in ("preview", "requested")
            if len(counts) == 1 and not item.diagnostic and not details and not receipt:
                continue
            if item.state == "inactive":
                description = f"Confirmed inactive ({item.observation.backend_state.name.lower()})"
            elif item.state == "unresolved":
                description = f"Unresolved job identity: {item.reason}; no request"
                if item.recorded_cancellation:
                    description += ". " + descriptions["recorded_cancellation"]
            elif item.state == "failed":
                description = f"Cancellation request failed: {item.reason}"
            else:
                description = descriptions[item.state]
            if item.state in ("preview", "requested") and item.diagnostic:
                description += "; live state unavailable"
            self.status_line(f"  {name}__{item.local}: {description}")
            if item.diagnostic or details or receipt:
                if item.observation is not None:
                    missing = "not submitted" if item.state == "not_admitted" else "unavailable"
                    self.status_line(f"    Submission: {item.observation.submission or missing}")
                    if item.observation.job_id is not None:
                        self.status_line(f"    Backend job: {item.observation.job_id}")
                    recorded_id = item.recorded_cancellation_job_id
                    if recorded_id is not None and recorded_id != item.observation.job_id:
                        self.status_line(f"    Backend job: {recorded_id} (at recorded cancellation)")

    def status(self, rows, total, *, expand=False):
        self.status_line(summary(rows, total), style="bold cyan")
        if not rows:
            self.status_line("No Tasks selected.")
            return
        headers = ["Task", *(["Target"] if expand else []), "State", "Jobs completed", "Detail"]
        entries = []
        for row in rows:
            cells = [row.task.name, *([""] if expand else []), row.state,
                     self.progress(row.completed, row.total), row.detail]
            entries.append((cells, row.state))
            if expand:
                for name, state in self._status_jobs(row):
                    entries.append((["", name, state, "", ""], state))
        headers = [Text(value) for value in headers]
        entries = [([value if isinstance(value, Text) else Text(value) for value in cells], state)
                   for cells, state in entries]
        widths = [max(cells[index].cell_len for cells in [headers, *(cells for cells, _ in entries)])
                  for index in range(len(headers))]
        if not self.terminal or sum(widths) + 2 * (len(widths) - 1) <= self.console.width:
            def line(cells):
                text = Text("  ").join(value + " " * (width - value.cell_len)
                                      for value, width in zip(cells, widths))
                text.rstrip()
                return text
            self.status_line(line(headers), style="bold")
            for cells, state in entries:
                self.status_line(line(cells), style=_VISUALS[state][1])
            return
        for index, row in enumerate(rows):
            if index:
                self.status_line("")
            self.status_line(row.task.name, style="bold")
            self.status_line("  State: " + row.state, style=_VISUALS[row.state][1])
            self.status_line(Text("  Jobs completed: ") + self.progress(row.completed, row.total))
            if row.detail:
                self.status_line("  " + row.detail)
            if expand:
                for name, state in self._status_jobs(row):
                    self.status_line("  " + name)
                    self.status_line("    State: " + state, style=_VISUALS[state][1])

    def _status_jobs(self, row):
        names = lifecycle_jobs(ordered_targets(row.task.structure))
        for index, local in enumerate(names):
            last = index == len(names) - 1
            branch = ("`- " if last else "|- ") if self.plain else ("└─ " if last else "├─ ")
            label = f" {_LIFECYCLE_NAMES[local]}" if local in _LIFECYCLE_NAMES else ""
            yield branch + f"{row.task.name}__{local}" + label, row.jobs[local]

    def plan(self, plan, rows, *, scheduler_dir, expand=False, preview=True):
        self.line("Run preview — no jobs will be submitted" if preview else "Execution plan", style="bold cyan")
        count = len(plan.tasks)
        self.line(f"Execution scope: {count} Task{'s' if count != 1 else ''} "
                  "(selected Tasks and required upstream Tasks).")
        if plan.blocked:
            self.notice(blockage_line(plan))
        removal = [task.name for task in plan.tasks if task.removal is not None]
        if removal:
            message = ("Would remove" if preview or plan.blocked else "Will remove")
            message += " previous retained results for Tasks: " + ", ".join(removal)
            message += (" if the blocked plan can proceed." if plan.blocked else
                        " when this plan is run." if preview else " during execution of this plan.")
            self.notice(message)
        table = Table(box=box.SIMPLE_HEAD, expand=True, padding=(0, 1))
        table.add_column("Task", ratio=2, min_width=12)
        table.add_column("Next action", width=11, no_wrap=True)
        table.add_column("Why", ratio=3)
        if self.plain or self.console.width < 64:
            self.line("Task / Next action / Why" if self.terminal else
                      f"{'Task':<33} {'Next action':<14} Why")
        for row in rows:
            task = row.task
            action = NEXT_ACTIONS[task.action]
            reason = plan_reason(task)
            if self.terminal and (self.plain or self.console.width < 64):
                self.line("Task " + task.name)
                self.line("  " + action, style="bold cyan")
                self.line("  " + reason)
            elif self.plain:
                self.line(f"{'Task ' + task.name:<33} {action:<14} {reason}")
            else:
                table.add_row(self.text(task.name), Text(action, style="bold cyan"),
                              self.text(reason))
        if not self.plain and self.console.width >= 64:
            self.console.print(table)
        if expand:
            for row in rows:
                self.details(row, scheduler_dir)
                if not plan.blocked:
                    for local in row.task.pending:
                        self.line(f"  Would submit {row.task.name}__{local}")
        self.recovery_notices(plan.tasks)
        if not plan.blocked:
            jobs = sum(len(task.pending) for task in plan.tasks)
            tasks = sum(bool(task.pending) for task in plan.tasks)
            label = "Would submit" if preview else "Planned submissions:"
            self.line(f"{label} {jobs} job{'s' if jobs != 1 else ''} across {tasks} Task{'s' if tasks != 1 else ''}.")

    @contextmanager
    def submission_progress(self, outcomes):
        outcomes = list(outcomes)
        if self.plain or not self.terminal:
            with activity("Waiting for scheduler..."):
                yield
            return

        def render():
            confirmed = sum(outcome.confirmed for outcome in outcomes)
            count = f"{confirmed}/{len(outcomes)} confirmed"
            row = Table.grid(padding=(0, 1))
            width = max(3, min(30, self.console.width - len(count) - 4))
            row.add_row(progress_bar(confirmed, len(outcomes), width), Text(count))
            return Group(Text("Submitting jobs"), row)

        with live_report(get_renderable=render, console=self.console, refresh_per_second=4,
                         redirect_stdout=False, redirect_stderr=False, vertical_overflow="visible"):
            yield

    def submissions(self, outcomes, *, interrupted=False, details=False):
        outcomes = list(outcomes)
        confirmed = [outcome for outcome in outcomes if outcome.confirmed]
        jobs, tasks = len(confirmed), len({outcome.task for outcome in confirmed})
        if interrupted:
            unknown = sum(outcome.entered and not outcome.confirmed for outcome in outcomes)
            unattempted = sum(not outcome.entered for outcome in outcomes)
            self.line("Submission interrupted", style="bold yellow")
            self.status_line(f"  {jobs} job{'s' if jobs != 1 else ''} confirmed submitted "
                             f"across {tasks} Task{'s' if tasks != 1 else ''}")
            self.status_line(f"  {unknown} submission acceptance{'s' if unknown != 1 else ''} unconfirmed")
            self.status_line(f"  {unattempted} planned job{'s' if unattempted != 1 else ''} not attempted")
            self.status_line("Already submitted jobs may continue; submission was not rolled back.")
        elif confirmed:
            summary = Text.assemble('Submitted ', (str(jobs), 'bold'),
                                    f" job{'s' if jobs != 1 else ''} across ", (str(tasks), 'bold'),
                                    f" Task{'s' if tasks != 1 else ''}.")
            if self.plain:
                self.line(summary.plain)
            else:
                self.console.print(Text.assemble(('✓', 'green'), ' ', summary))
        else:
            self.line("No new jobs were submitted.")
        receipts = outcomes if details else [outcome for outcome in outcomes
                                            if outcome.failed or outcome.entered and not outcome.confirmed]
        if interrupted and not receipts:
            receipts = confirmed
        if receipts:
            self.line("Submission outcomes:" if details else "Submissions requiring attention:")
            for outcome in receipts:
                state = ("confirmed submitted" if outcome.confirmed else
                         "acceptance unconfirmed" if outcome.entered else "not attempted")
                if outcome.failed and outcome.confirmed:
                    state += "; later submission step failed"
                elif outcome.failed and not outcome.entered:
                    state += "; pre-admission failed"
                self.line(f"  {outcome.task}__{outcome.local}: {state}")
                if outcome.attempt:
                    self.line("    Attempt: " + outcome.attempt)
                if outcome.submission:
                    self.line("    Submission: " + outcome.submission)
                if outcome.job_id is not None:
                    self.line(f"    Backend job: {outcome.job_id}")

    def details(self, row, scheduler_dir):
        task = row.task
        self.line(f"Details for Task {task.name}:")
        self.line(f"  State: {row.state}; Jobs completed: {row.progress}")
        names = lifecycle_jobs(ordered_targets(task.structure))
        table = Table(box=None, show_header=False, padding=(0, 1))
        table.add_column(ratio=2, min_width=12)
        table.add_column(width=12, no_wrap=True)
        for local in names:
            name = _LIFECYCLE_NAMES.get(local, local)
            state = row.jobs[local]
            style = "dim" if local in _LIFECYCLE_NAMES else ""
            if self.terminal and self.console.width < 48:
                self.line("  " + name, style=style)
                if self.plain:
                    self.line("    " + state)
                else:
                    self.console.print(Text("    ") + self.state(state), no_wrap=False, overflow="fold")
            elif self.plain:
                width = max(1, self.console.width - 16) if self.terminal else 28
                self.line(f"  {name:<{width}}  {state}")
            else:
                table.add_row(self.text(name, style=style), self.state(state))
        if not self.plain and self.console.width >= 48:
            self.console.print(table)
        for line in (f"Condition: {condition(task)}", f"Next action: {NEXT_ACTIONS[task.action]}", f"Reason: {format_reason(task.reason)}",
                     *task_details(self.store, task, scheduler_dir)):
            self.line("  " + line)


def output_options(command):
    for name, help_text in (
        ("details", "Expand whole Tasks with lifecycle jobs and diagnostics."),
        ("plain", "Use undecorated output."),
    ):
        if not isinstance(command, click.Command) or not any(parameter.name == name for parameter in command.params):
            command = click.option("--" + name.replace("_", "-"), is_flag=True, help=help_text)(command)
    return command
