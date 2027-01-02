"""Render Task status and execution plans for plain and decorated terminals."""

import shlex
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Literal

import click
from rich import box
from rich.console import Group
from rich.table import Table
from rich.text import Text

from gwflow.authoring.dependency_graph import is_composite, ordered_targets
from gwflow.authoring.names import public_job_name
from gwflow.authoring.workflow import lifecycle_jobs
from gwflow.display.activity import activity, live_report
from gwflow.display.progress import progress_bar, progress_display
from gwflow.display.states import STATE_STYLES
from gwflow.reports.output import ReportOutput
from gwflow.reports.task_details import blockage_line, condition, task_details
from gwflow.reports.task_status import (
    ATTENTION,
    DIAGNOSTIC_JOBS,
    NEXT_ACTIONS,
    StatusTree,
    ancestor_context,
    blocking_detail,
    bracket_children,
    format_reason,
    group_progress,
    job_diagnostics,
    observed_jobs,
    overview_counts,
    required_followup,
    subtree_progress,
    summary,
)

_TARGET_LABEL = "  Targets completed:"
_LIFECYCLE_NAMES = {"gwflow_prepare": "[preparation]", "gwflow_complete": "[completion]"}


def _row_progress(rows):
    return subtree_progress(row.target_progress for row in rows)


@dataclass
class _StatusLine:
    kind: Literal["task", "job", "context", "group"]
    label: str
    state: str = ""
    progress: Text = field(default_factory=Text)
    detail: str = ""

    def cells(self, target_column):
        labels = [Text(self.label)]
        if target_column:
            labels.insert(0 if self.kind == "job" else 1, Text())
        return [*labels, Text(self.state), self.progress, Text(self.detail)]

    @property
    def style(self):
        if self.kind == "group":
            return "bold cyan"
        return "dim" if self.kind == "context" else STATE_STYLES[self.state][1]


class Report(ReportOutput):
    def state(self, name):
        symbol, style = STATE_STYLES[name]
        return Text(f"{symbol} {name}", style=style, no_wrap=True)

    def progress(self, completed, total):
        if not total:
            return Text("—" if self.unicode else "-")
        fraction = f"{'?' if completed is None else completed}/{total}"
        if self.plain:
            return Text(fraction)
        # Reserve the stacked label, both spaces and the bar's brackets.
        available = self.console.width - len(_TARGET_LABEL) - len(fraction) - len("  []")
        return progress_display(completed, total, max(3, min(18, available)))

    def _stacked_targets(self, progress):
        # If even the minimum bar cannot fit, move the whole count to the next line.
        separator = " " if len(_TARGET_LABEL) + 1 + progress.cell_len <= self.console.width else "\n    "
        return Text(_TARGET_LABEL + separator) + progress

    def _state_counts(self, counts):
        labels = []
        for state, count in counts.items():
            label = f"{count} {state}"
            if self.plain:
                labels.append(Text(label))
            else:
                symbol, style = STATE_STYLES[state]
                labels.append(Text(f"{symbol} {label}", style=style))
        return Text(", ").join(labels)

    def overview(self, groups, rows, total, *, matching=None, show_targets=False):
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
        visible = [group for group in groups if matching is None or not matching.isdisjoint(group.members)]
        if not visible:
            self.status_line("No Tasks match the filter." if rows else "No Tasks selected.")
            return
        width = max(5, *(Text(group.label).cell_len for group in visible))
        self.status_line("")
        progress = _row_progress(rows) if show_targets else {}
        entries = []
        for group in visible:
            members = [selected[name] for name in group.members]
            counts = overview_counts(members)
            fraction = self.progress(counts['reusable'], len(members))
            if not self.plain:
                symbol, style = STATE_STYLES["reusable"]
                fraction = Text(f"{symbol} ", style=style) + fraction
            other = self._state_counts({state: count for state, count in counts.items() if state != "reusable"})
            if matching is not None:
                count = sum(row.task.name in matching for row in members)
                if other.plain:
                    other += Text("; ")
                other += Text(f"{count} Task{'s match' if count != 1 else ' matches'} the filter")
            targets = Text()
            if show_targets:
                counts = group_progress(group.members, progress)
                targets = self.progress(counts.completed, counts.total)
            entries.append((group.label, fraction, other, targets))
        fraction_width = max(8, *(fraction.cell_len for _, fraction, _, _ in entries))
        states_width = max(len("Other states"), *(other.cell_len for _, _, other, _ in entries))
        heading = f"{'Group':<{width}}  {'Reusable':>{fraction_width}}  Other states"
        if show_targets:
            heading += " " * (states_width - len("Other states") + 2) + "Targets completed"
        lines = []
        for label, fraction, other, targets in entries:
            line = Text(label + " " * (width - Text(label).cell_len + 2 + fraction_width - fraction.cell_len))
            line += fraction
            if other.plain or show_targets:
                line += Text("  ") + other
            if show_targets:
                line += Text(" " * (states_width - other.cell_len + 2)) + targets
            lines.append(line)
        if not self.terminal or max(Text(heading).cell_len, *(line.cell_len for line in lines)) <= self.console.width:
            self.status_line(heading, style="bold")
            for line in lines:
                render(line)
        else:
            for index, (label, fraction, other, targets) in enumerate(entries):
                if index:
                    self.status_line("")
                self.status_line(label, style="bold")
                render(Text("  Reusable: ") + fraction)
                if show_targets:
                    render(self._stacked_targets(targets))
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
                if row.upstream:
                    detail.append(row.upstream)
                if row.task.action == "blocked":
                    detail.append(blocking_detail(row.task.reason, self.hints))
                if row.task.action == "compact":
                    detail.append(row.task.reason)
                detail.extend(job_diagnostics(jobs, state))
                if unavailable:
                    detail.append("observations incomplete")
                if row.completed_targets is None:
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
                    self.status_line("      " + blocking_detail(task.reason, self.hints))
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
            click.echo("  " + shlex.join(self.hints("recover", name)), color=False, file=self.stream)
        self.status_line("Recovery records your assertion; it submits no jobs and does not establish success.")

    def _connector(self, last):
        if self.plain:
            return "`- " if last else "|- "
        return "└─ " if last else "├─ "

    def _status_rows(self, rows, tree, expand, progress):
        visible = {row.task.name: row for row in rows}
        children = tree.children if tree else {"": list(visible)}

        def branch(parent, indent, completing=False):
            siblings = children[parent]
            for index, name in enumerate(siblings):
                last = index == len(siblings) - 1 and not completing
                row = visible.get(name)
                prefix = indent + self._connector(last) if parent else ""
                label = prefix + name
                if tree and name in tree.groups:
                    group = tree.groups[name]
                    yield _StatusLine("group", prefix + "[group] " + group.label,
                                      progress=self.progress(group.targets.completed, group.targets.total),
                                      detail=group.reuse)
                elif row is None:
                    yield _StatusLine("context", label + " (context)")
                else:
                    counts = progress[name]
                    detail = row.detail
                    if expand and is_composite(row.task.structure):
                        parts = [detail, *counts.unknown_descendants(name)]
                        detail = "; ".join(filter(None, parts))
                    yield _StatusLine("task", label, row.state, self.progress(counts.completed, counts.total), detail)
                guide = "   " if last else ("|  " if self.plain else "│  ")
                prefix = indent + guide if parent else ""
                jobs = self._status_jobs(row) if expand and row else ()
                lines = [_StatusLine("job", prefix + job, state) for job, state in jobs]
                subtree = branch(name, prefix, completing=bool(lines)) if children.get(name) else ()
                yield from bracket_children(lines, subtree)

        yield from branch("", "")

    def status(self, rows, total, *, expand=False, tree=None, selected=None):
        self.status_line(summary(rows, total), style="bold cyan")
        if not rows:
            self.status_line("No Tasks selected.")
            return
        if not tree and (context := ancestor_context(row.task.name for row in rows)):
            self.status_line(context, style="dim")
        target_column = expand and not tree
        headers = ["Task / Target" if tree and expand else "Task", *(["Target"] if target_column else []),
                   "State", "Targets completed", "Detail"]
        headers = [Text(value) for value in headers]
        selected = rows if selected is None else selected
        progress = _row_progress(selected)
        hierarchy = StatusTree({row.task.name: row.state for row in selected}, progress,
                               {row.task.name for row in rows}, **tree) if tree else None
        entries = list(self._status_rows(rows, hierarchy, expand, progress))
        table = [entry.cells(target_column) for entry in entries]
        widths = [max(cell.cell_len for cell in column) for column in zip(headers, *table, strict=True)]
        gaps = len(widths) - 1
        padding = 1 if self.terminal and sum(widths) + 2 * gaps > self.console.width else 2
        if not self.terminal or sum(widths) + padding * gaps <= self.console.width:
            def line(cells):
                text = Text(" " * padding).join(value + " " * (width - value.cell_len)
                                                for value, width in zip(cells, widths))
                text.rstrip()
                return text
            self.status_line(line(headers), style="bold")
            for entry, cells in zip(entries, table, strict=True):
                self.status_line(line(cells), style=entry.style)
            return

        self._stacked_status(entries, tree)

    def _stacked_status(self, entries, tree):
        def identifier(value, style=""):
            if tree:
                # Let the terminal wrap the name and connector as a unit.
                self.console.print(Text(value, style="" if self.plain else style), soft_wrap=True)
            else:
                self.status_line(value, style=style)

        for index, entry in enumerate(entries):
            if entry.kind == "context":
                identifier(entry.label, style=entry.style)
                continue
            if entry.kind == "job":
                identifier(entry.label if tree else "  " + entry.label)
                self.status_line("    State: " + entry.state, style=entry.style)
                continue
            if index:
                self.status_line("")
            identifier(entry.label, style=entry.style if entry.kind == "group" else "bold")
            if entry.kind != "group":
                self.status_line("  State: " + entry.state, style=entry.style)
            self.status_line(self._stacked_targets(entry.progress))
            if entry.detail:
                self.status_line("  " + entry.detail)

    def _status_jobs(self, row):
        names = lifecycle_jobs(ordered_targets(row.task.structure))
        for index, local in enumerate(names):
            last = index == len(names) - 1
            branch = self._connector(last)
            label = f" {_LIFECYCLE_NAMES[local]}" if local in _LIFECYCLE_NAMES else ""
            yield branch + public_job_name(row.task.name, local) + label, row.jobs[local]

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
            reason = row.reason_summary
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
                        self.line(f"  Would submit {public_job_name(row.task.name, local)}")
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
        for line in (f"Condition: {condition(task)}", f"Next action: {NEXT_ACTIONS[task.action]}", f"Reason: {format_reason(row.reason)}",
                     *task_details(self.store, task, scheduler_dir)):
            self.line("  " + line)
