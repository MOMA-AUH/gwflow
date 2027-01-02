"""Derive progress, states and reasons from captured Task observations."""

import shlex
from collections import Counter
from dataclasses import dataclass, field
from graphlib import CycleError, TopologicalSorter
from heapq import heappop, heappush
from typing import Literal

from gwf.backends import BackendStatus

from gwflow.authoring.dependency_graph import is_composite, ordered_targets, producer_names
from gwflow.authoring.names import is_child_name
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
    completed_targets: int | None
    upstream: str = ""
    own_state: str = field(init=False)
    cause: str | None = None

    def __post_init__(self):
        self.own_state = self.state

    @property
    def progress(self):
        return f"{'?' if self.completed is None else self.completed}/{self.total}"

    @property
    def target_progress(self):
        """Use current job states after applying retry and fresh-attempt rules."""
        return TaskProgress(name=self.task.name, completed=self.completed_targets,
                            total=len(self.task.structure["targets"]), detail=self.detail)

    def snapshot_summary(self):
        """Share Task identity, state and target counts between status and wait."""
        targets = self.target_progress
        return {"name": targets.name, "attempt": self.task.attempt["attempt"] if self.task.attempt else None,
                "state": self.state, "completed": targets.completed, "total": targets.total, "detail": targets.detail}

    @property
    def in_composition(self):
        return is_composite(self.task.structure) or is_child_name(self.task.name)

    def with_upstream(self, reason):
        return "; ".join(filter(None, (self.upstream, reason)))

    @property
    def reason(self):
        return self.with_upstream(self.task.reason)

    @property
    def reason_summary(self):
        return self.with_upstream(plan_reason(self.task))

    @property
    def reason_details(self):
        if self.task.action != "fresh":
            return [self.reason]
        details = self.task.reason_details or []
        return [self.upstream, *details] if self.upstream else details


@dataclass(frozen=True, kw_only=True)
class TaskProgress:
    name: str
    completed: int | None
    total: int
    detail: str


@dataclass
class SubtreeProgress:
    completed: int | None
    total: int
    unknown: list[TaskProgress] = field(default_factory=list)

    def unknown_descendants(self, name):
        return [f"{task.name}: {task.detail}" for task in self.unknown if task.name != name]

    def include(self, child):
        self.total += child.total
        self.unknown.extend(child.unknown)
        if self.completed is None or child.completed is None:
            self.completed = None
        else:
            self.completed += child.completed


def snapshot_progress(tasks):
    """Combine the current computation target counts captured for each Task."""
    return subtree_progress(
        TaskProgress(name=task["name"], completed=task["completed"], total=task["total"], detail=task["detail"])
        for task in tasks)


def subtree_progress(observations):
    """Roll up each selected Task once, before filtering the visible rows."""
    progress = {}
    for task in observations:
        counts = progress[task.name] = SubtreeProgress(task.completed, task.total)
        if task.completed is None:
            counts.unknown.append(task)
    # Dependency order places children before their parent. Only composition
    # contributes to progress, even when siblings also depend on one another.
    for name, child in progress.items():
        parent = progress.get(name.rpartition("/")[0])
        if parent is not None:
            parent.include(child)
    return progress


@dataclass
class TaskGroup:
    prefix: str
    factory: str
    label: str
    members: list[str]

    @property
    def qualified(self):
        return f"{self.prefix}@{self.factory}"


def status_view(selectors, *, has_composites, tree, grouped, details) -> Literal["tree", "groups", "tasks"]:
    """Choose the initial view from the whole workflow, before narrowing the rows."""
    if tree or (has_composites and not grouped):
        return "tree"
    if (grouped or not selectors) and not details:
        return "groups"
    return "tasks"


def show_group_targets(explicit, composition):
    """Keep the compact default overview for ordinary-only workflows."""
    return explicit or any(composition)


def task_groups(workflow, plan=None):
    """Resolve labels and group order from the entire current declaration."""
    groups = {}
    names = (task.name for task in task_order(workflow, plan)) if plan is not None else workflow._tasks
    for name in names:
        naming = workflow._naming_at(name)
        key = naming.factory, naming.prefix
        if key not in groups:
            groups[key] = TaskGroup(naming.prefix, naming.factory, naming.prefix, [])
        groups[key].members.append(name)
    prefixes = Counter(group.prefix for group in groups.values())
    for group in groups.values():
        if prefixes[group.prefix] > 1:
            group.label = group.qualified
    return list(groups.values())


def selected_groups(workflow, plan, names):
    """Keep the original labels and ordering when limiting membership to the selection."""
    for group in task_groups(workflow, plan):
        group.members = [name for name in group.members if name in names]
        if group.members:
            yield group


def task_order(workflow, plan):
    """Choose the earliest declared eligible Task at each dependency step."""
    planned = {task.name: task for task in plan.tasks}
    remaining = {name: planned[name] for name in workflow._tasks if name in planned}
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


def pending_composite_completion(task):
    return is_composite(task.structure) and task.action == "continue" and task.pending == ["gwflow_complete"]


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
    elif pending_composite_completion(task):
        detail.append(plan_reason(task))
    elif task.action == "transfer":
        detail.append("results transfer needs recovery")
    if task.action == "deferred":
        detail.append(required_followup(task))
    if task.restart_required and task.attempt:
        detail.append("fresh attempt required")
    if task.action in ("retry", "prepare"):
        detail.append("retry available")
    detail.extend(job_diagnostics(counts, state))
    targets = [jobs[local] for local in task.structure["targets"]]
    completed_targets = None if "unknown" in targets else targets.count("completed")
    if completed_targets is None:
        if not task.observations_available:
            detail.append("progress not assessed: " + (blocking_reason(task.reason) or task.reason))
        else:
            detail.append("progress unavailable: unresolved submission")
    return TaskRow(task, state, completed, len(jobs), "; ".join(detail), jobs, completed_targets)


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
    if pending_composite_completion(task):
        return "composite Completion pending"
    if task.action == "blocked":
        concise = blocking_reason(task.reason)
        if concise == "image unavailable":
            return "image unavailable; check image access"
        if concise:
            return concise + "; resolve before proceeding"
        return "validation prevents proceeding; see --details"
    if task.action == "fresh":
        cause = task.output_demand or task.reason.split(";", 1)[0].split(":", 1)[0]
        return cause + "; fresh attempt required"
    if task.action == "repair" and task.output_demand:
        return task.output_demand + "; restore from valid work"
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


@dataclass(frozen=True)
class DependencyProblem:
    source: TaskRow
    failed_completion: str | None

    @property
    def origin(self):
        return self.source.cause or self.source.task.name

    @property
    def priority(self):
        return ATTENTION.index(self.source.state)


def inherited_cause(row, upstream, affected):
    if row.own_state not in ATTENTION:
        return upstream.origin
    if row.own_state == "blocked" or row.jobs["gwflow_prepare"] not in ("failed", "canceled"):
        return None
    # Local workers can fail every job waiting for a failed producer. A later
    # problem with that producer doesn't explain an independent preparation failure.
    preparation = row.task.submissions["gwflow_prepare"]
    waiting = (preparation.intent or {}).get("waiting_for_completions", {})
    for name, problem in affected.items():
        if problem.failed_completion and waiting.get(name) == problem.failed_completion:
            return problem.origin


def explain_dependency(row, problems, hints):
    """Keep the original cause across nested Tasks and canceled dependents."""
    task = row.task
    affected = {name: problems[name] for name in producer_names(task.structure) if name in problems}
    upstream = min(affected.values(), key=lambda problem: problem.priority, default=None)
    if upstream:
        row.cause = inherited_cause(row, upstream, affected)
    cause = upstream.source if upstream else None
    if row.state in ATTENTION and (not upstream or ATTENTION.index(row.state) < upstream.priority):
        cause = row
    if cause:
        completion = task.submissions.get("gwflow_complete")
        failed = completion and completion.state in ("failed", "cancelled")
        problems[task.name] = DependencyProblem(cause, completion.submission if failed else None)
    if not row.in_composition:
        return
    if cause and cause is not row:
        row.upstream = f"Task {cause.task.name} {cause.state}"
        if cause.state == "blocked":
            row.upstream += f" ({blocking_detail(cause.task.reason, hints)})"
        elif cause.task.action == "compact":
            row.upstream += f" ({cause.task.reason})"
        if is_composite(task.structure):
            row.state = cause.state
    if task.deferred_by and (not cause or task.deferred_by != cause.task.name):
        row.upstream = row.with_upstream(f"awaiting recovery of {task.deferred_by}")
    row.detail = row.with_upstream(row.detail)


def subtree_selection(plan, matches):
    """Include child membership without selecting other required producers."""
    selected = set(matches)
    # In reverse dependency order each composite precedes all its children.
    for task in reversed(plan.tasks):
        if task.name in selected:
            selected.update(task.structure.get("children", ()))
    return selected


def task_children(names):
    """Keep dependency order among siblings and include paths to selected descendants."""
    children = {"": []}

    def add_path(name):
        if name in children:
            return
        parent = name.rpartition("/")[0]
        add_path(parent)
        children[parent].append(name)
        children[name] = []

    for name in names:
        add_path(name)
    return children


@dataclass
class GroupSummary:
    label: str
    reusable: int
    total: int
    targets: SubtreeProgress

    @property
    def reuse(self):
        return f"{self.reusable}/{self.total} reusable"


def group_progress(members, progress):
    """A member nested in another member is already counted in its ancestor's subtree."""
    names = set(members)
    targets = SubtreeProgress(0, 0)
    for name in members:
        if names.isdisjoint(ancestor_names([name])):
            targets.include(progress[name])
    return targets


def tree_structure(workflow, plan, names):
    """Keep sibling dependencies through required Tasks outside the selection."""
    paths = names | ancestor_names(names)
    dependencies = {}
    for task in plan.tasks:
        for ref in task.structure["inputs"]:
            if not isinstance(ref, dict):
                continue
            producer = ref["task"]
            # An input can cross enclosing Tasks that only appear as context.
            # Order the reader's branch in the producer's sibling namespace.
            parent, separator, _ = producer.rpartition("/")
            scope = parent + separator
            reader = scope + task.name.removeprefix(scope).partition("/")[0]
            producers = dependencies.setdefault(reader, set())
            if producer in paths:
                producers.add(producer)
            else:
                producers.update(dependencies.get(producer, ()))
    return {
        "groups": [dict(label=group.label, key=group.qualified, members=group.members)
                   for group in selected_groups(workflow, plan, names)],
        "sibling_dependencies": {name: sorted(inputs) for name, inputs in dependencies.items() if name in paths},
    }


def _branch_order(branches, dependencies):
    """Choose the earliest eligible branch, considering every member's inputs."""
    graph = {key: set() for key in branches.values()}
    for name, branch in branches.items():
        for producer in dependencies.get(name, ()):
            if producer in branches and branches[producer] != branch:
                graph[branch].add(branches[producer])
    sorter = TopologicalSorter(graph)
    sorter.prepare()
    rank = {key: index for index, key in enumerate(graph)}
    ordered, ready = [], []
    while sorter.is_active():
        for key in sorter.get_ready():
            heappush(ready, (rank[key], key))
        _, key = heappop(ready)
        ordered.append(key)
        sorter.done(key)
    return ordered


def _ordered_branches(siblings, grouped, dependencies):
    if not any(name in grouped for name in siblings):
        return siblings
    branches = {name: grouped.get(name, name) for name in siblings}
    if not any(name in dependencies for name in siblings):
        return list(dict.fromkeys(branches.values()))
    conflicts = {}
    while True:
        try:
            ordered = _branch_order(branches, dependencies)
            break
        except CycleError as error:
            # The original workflow is acyclic. Separate the conflicting
            # groups, then restore each that still permits dependency order.
            cycle = set(error.args[1])
            if cycle.issubset(branches):
                raise
            for name, key in branches.items():
                if key != name and key in cycle:
                    conflicts.setdefault(key, {})[name] = key
                    branches[name] = name
    for members in conflicts.values():
        try:
            ordered = _branch_order(branches | members, dependencies)
        except CycleError:
            continue
        branches.update(members)
    return ordered


class StatusTree:
    """Group selected siblings within each parent before pruning hidden paths."""

    def __init__(self, states, progress, visible, *, groups, sibling_dependencies):
        self.groups = {}
        self.children = {}
        grouped = {}
        candidates = {}
        for group in groups:
            siblings = {}
            for name in group["members"]:
                siblings.setdefault(name.rpartition("/")[0], []).append(name)
            for parent, members in siblings.items():
                if len(members) < 2:
                    continue
                # Qualified group keys contain @, which is invalid in Task names.
                key = parent + "/" + group["key"]
                candidates[key] = group["label"], members
                grouped.update(dict.fromkeys(members, key))
        for parent, siblings in task_children(states).items():
            self.children[parent] = _ordered_branches(siblings, grouped, sibling_dependencies)
            for key in self.children[parent]:
                if key in candidates:
                    label, members = candidates[key]
                    reusable = sum(states[name] == "reusable" for name in members)
                    self.groups[key] = GroupSummary(label, reusable, len(members), group_progress(members, progress))
                    self.children[key] = members
        self.parents = {child: parent for parent, children in self.children.items() for child in children}
        shown = self.ancestors(visible).union(visible)
        self.children = {parent: [name for name in children if name in shown]
                         for parent, children in self.children.items() if not parent or parent in shown}

    def path_to_root(self, name):
        while name:
            yield name
            name = self.parents[name]

    def ancestors(self, names):
        ancestors = set()
        for name in names:
            for parent in self.path_to_root(self.parents[name]):
                if parent in ancestors:
                    break
                ancestors.add(parent)
        return ancestors


def bracket_children(jobs, children):
    """Keep preparation and computation before the subtree, Completion after it."""
    yield from jobs[:-1]
    yield from children
    yield from jobs[-1:]


def ancestor_names(names):
    ancestors = set()
    for name in names:
        parent = name.rpartition("/")[0]
        while parent and parent not in ancestors:
            ancestors.add(parent)
            parent = parent.rpartition("/")[0]
    return ancestors


def ancestor_context(names):
    """Derive missing ancestors from Qualified Task names without inspecting them."""
    visible = set(names)
    ancestors = ancestor_names(visible) - visible
    if ancestors:
        return "Ancestor Tasks: " + ", ".join(sorted(ancestors))
    return ""


def selected_rows(workflow, plan, *, names=None, statuses=(), hints=CommandHints(), capture_causes=False):
    rows = []
    problems = {}
    trace_dependencies = workflow._has_composites or capture_causes
    for task in task_order(workflow, plan):
        selected = names is None or task.name in names
        if not selected and not trace_dependencies:
            continue
        row = task_row(task, hints)
        if trace_dependencies:
            explain_dependency(row, problems, hints)
        if selected and (not statuses or row.state in statuses):
            rows.append(row)
    return rows
