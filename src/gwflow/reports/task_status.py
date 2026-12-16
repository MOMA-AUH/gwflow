"""Derive progress, states and reasons from captured Task observations."""

import shlex
from collections import Counter
from dataclasses import dataclass

from gwf.backends import BackendStatus

from gwflow.authoring.dependency_graph import ordered_targets, producer_names
from gwflow.authoring.workflow import lifecycle_jobs
from gwflow.planning.plan import TaskObservation
from gwflow.reports.command_hints import CommandHints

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


def task_row(task, hints=CommandHints()):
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
        detail.append(blocking_detail(task.reason, hints))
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


def blocking_detail(reason, hints):
    concise = blocking_reason(reason)
    if concise:
        return concise
    command = hints("run", "--dry-run", "--details", *hints.selectors)
    return "validation prevents proceeding; see " + shlex.join(command)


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


def selected_rows(workflow, plan, *, names=None, statuses=(), hints=CommandHints()):
    rows = []
    for task in task_order(workflow, plan):
        if names is not None and task.name not in names:
            continue
        row = task_row(task, hints)
        if not statuses or row.state in statuses:
            rows.append(row)
    return rows
