"""Browse groups, Tasks and their current jobs."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING, cast

from rich.cells import cell_len
from rich.text import Text
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Vertical, VerticalScroll
from textual.widgets import DataTable, OptionList, Static
from textual.widgets.option_list import Option

from gwflow.authoring.names import is_child_name
from gwflow.browser.history import HistoryPanel
from gwflow.browser.job_details import JobView
from gwflow.browser.task_reason import TaskReason
from gwflow.browser.widgets import (
    Breadcrumb,
    BrowserView,
    ContextPrompt,
    GroupPrompt,
    JobColumns,
    JobPrompt,
    NavigableList,
    ProgressColumns,
    TaskPrompt,
    TreeGroupPrompt,
    TreePrefix,
    VimScroll,
    job_state_text,
    state_text,
    task_summary,
)
from gwflow.display.progress import target_display
from gwflow.reports.task_status import (
    ACTIVE, ATTENTION, GroupSummary, StatusTree, ancestor_context, bracket_children, group_progress, show_group_targets,
)

if TYPE_CHECKING:
    from gwflow.browser.app import StatusBrowser


class GroupsView(BrowserView):
    def __init__(self, *, explicit=True):
        super().__init__(["Groups"])
        self.explicit = explicit
        self.groups = []

    def compose(self) -> ComposeResult:
        self.groups = []
        yield self.heading()
        yield self.scope()
        yield from self.notices()
        options = []
        columns = ProgressColumns(max((cell_len(group['label']) for group in self.snapshot['groups']), default=8),
                               max((len(f"{len(group['members'])}/{len(group['members'])}")
                                    for group in self.snapshot['groups']), default=3))
        tasks = {task["name"]: task for task in self.snapshot["tasks"]}
        show_targets = show_group_targets(self.explicit, (task.get("in_composition") for task in tasks.values()))
        for group in self.snapshot["groups"]:
            members = [tasks[name] for name in group["members"]]
            matching = sum(self.app.matches(task) for task in members)
            if not matching:
                continue
            self.groups.append(group)
            counts = Counter("active" if task["state"] in ACTIVE else task["state"] for task in members)
            targets = group_progress(group["members"], self.snapshot["progress"]) if show_targets else None
            options.append(Option(GroupPrompt(group["label"], counts, len(members),
                                              matching if (self.app.statuses or
                                                           self.app.name_query) else None,
                                              columns, targets),
                                  id="group:" + group["key"]))
        yield self.listing(options, columns, "Groups")
        yield self.footer()

    def on_mount(self):
        self.set_focus(self.query_one(OptionList))

    def on_option_list_option_selected(self, event):
        group = self.groups[event.option_index]
        self.app.push_screen(TasksView(group["members"], [*self.breadcrumb, group["label"]], group["label"],
                                       group_key=group["key"]))


def task_id(name):
    return "task:" + name


@dataclass
class TaskItem:
    name: str
    label: str
    task: dict | None
    job: dict | None = None
    group: GroupSummary | None = None
    prefix: TreePrefix = TreePrefix()
    problems: str = ""

    @property
    def identifier(self):
        return "job:" + self.job["name"] if self.job else task_id(self.name)

    @property
    def detail(self):
        diagnostics = self.task["detail"] if self.task and not self.job else ""
        return "\n".join(filter(None, (self.problems, diagnostics)))

    def option(self, columns, progress):
        if self.job:
            prompt = JobPrompt(self.job, columns, self.label, prefix=self.prefix)
        elif self.group:
            prompt = TreeGroupPrompt(self.group, columns, self.prefix, detail=self.problems)
        elif self.task is None:
            prompt = ContextPrompt(self.label, self.prefix, self.problems)
        else:
            counts = progress[self.name]
            row = dict(self.task, completed=counts.completed, total=counts.total, detail=self.detail)
            prompt = TaskPrompt(row, columns, self.label, prefix=self.prefix)
        return Option(prompt, id=self.identifier)


class TasksView(BrowserView):
    show_full_name_in_details = False

    def __init__(self, members=None, breadcrumb=None, group=None, *, show_jobs=False, group_key=None):
        super().__init__(breadcrumb or ["Tasks"])
        self.members, self.group, self.show_jobs = members, group, show_jobs
        self.group_key = group_key
        self.items = []

    def prepare_list(self, tasks):
        if self.group is None:
            return ancestor_context(tasks)

    def task_items(self, tasks, show_keys):
        for name, task in tasks.items():
            label = (task.get('instance_key', name) or '(no key)') if show_keys else name
            yield TaskItem(name, label, task)
            if self.show_jobs:
                for job in task["jobs"]:
                    yield TaskItem(name, "  " + job["local"], task, job)

    def compose(self) -> ComposeResult:
        yield self.heading()
        yield self.scope()
        yield from self.notices()
        tasks = {task["name"]: task for task in self.snapshot['tasks'] if self.app.matches(task)
                 and (self.members is None or task['name'] in self.members)}
        if context := self.prepare_list(tasks):
            yield Static(Text(context, style="dim", no_wrap=True))
        options, columns = self.task_options(tasks)
        yield self.listing(options, columns, self.group if self.group is not None else "Selected Tasks")
        yield self.footer()

    def task_options(self, tasks):
        # Instance keys are captured from naming metadata: neither a qualified
        # group label nor splitting a name on '__' reliably identifies the key.
        # Children of different parents can have the same local name and key.
        show_keys = self.group is not None and not any(map(is_child_name, self.members))
        self.items = list(self.task_items(tasks, show_keys))
        visible = [item.task for item in self.items if item.task and not item.job]
        states = [state_text(task['state']).cell_len for task in visible]
        states.extend(job_state_text(item.job).cell_len for item in self.items if item.job)
        progress = [self.snapshot["progress"][task["name"]] for task in visible]
        for item in self.items:
            if item.group:
                states.append(len(item.group.reuse))
                progress.append(item.group.targets)
        columns = ProgressColumns(max((item.prefix.width + cell_len(item.label) for item in self.items), default=8),
                                  max((len(f"{counts.completed}/{counts.total}") for counts in progress), default=3),
                                  minimum_name_width=max((item.prefix.minimum_name_width for item in self.items), default=12),
                                  progress_label="Targets completed", state_width=max(states, default=5),
                                  name_label="Instance" if show_keys else "Name",
                                  detail_width=max((cell_len(task_summary(item.detail)) for item in self.items), default=0))
        options = [item.option(columns, self.snapshot["progress"]) for item in self.items]
        return options, columns

    def on_mount(self):
        listing = self.query_one(OptionList)
        self.set_focus(listing)
        self.highlight_match(listing)

    def highlight_match(self, listing):
        if self.group is None:
            for index, item in enumerate(self.items):
                if item.task and item.job is None and item.task.get("explicit_match"):
                    listing.highlighted = index
                    break

    def footer(self):
        logs = [('l', 'Logs')] if self.show_jobs else []
        return self.shortcut_bar(('Enter', 'Open'), ('↑↓/jk', 'Select'), *logs, ('/', 'Search'),
                                 ('f', 'Filter'), ('r', 'Refresh'), ('g', 'Groups'))

    def selection(self):
        index = self.query_one(OptionList).highlighted
        if index is not None and index < len(self.items):
            item = self.items[index]
            return item.task, item.job
        return None, None

    def observe_snapshot(self):
        if self.group is None:
            return True
        group = next((group for group in self.snapshot["groups"] if group["key"] == self.group_key), None)
        if group is None or not any(self.app.matches(task) for task in self.snapshot["tasks"]
                                    if task['name'] in group['members']):
            return False
        self.members = group["members"]
        self.group = group["label"]
        self.breadcrumb = [*self.breadcrumb[:-1], self.group]
        return True

    def on_option_list_option_selected(self, event):
        item = self.items[event.option_index]
        task, job = item.task, item.job
        if task is None:
            return
        breadcrumb = [*self.breadcrumb, task["name"]]
        self.app.push_screen(TaskView(task, breadcrumb, show_name=self.show_full_name_in_details) if job is None
                             else JobView(task, job, [*breadcrumb, job["local"]]))


class TreeProblems:
    """Count selected descendants before filtering, keeping origins for navigation."""

    def __init__(self, tasks, hierarchy):
        self.counts = defaultdict(Counter)
        self.affected = set()
        self.origins = set()
        for task in tasks:
            state = task.get("own_state", task["state"])
            if task.get("cause"):
                if task["composite"]:
                    continue
                state = "blocked"
            elif state in ATTENTION:
                self.origins.add(task["name"])
            if state in ATTENTION:
                self.affected.add(task["name"])
                for parent in hierarchy.path_to_root(hierarchy.parents[task["name"]]):
                    self.counts[parent][state] += 1

    def summary(self, name, task, expanded):
        counts = self.counts.get(name)
        if not counts:
            return ""
        parts = []
        if task and name in self.origins:
            parts.append("Own lifecycle: " + task.get("own_state", task["state"]))
        if not expanded:
            states = ("failed", "blocked", "canceled")
            parts.append("Descendants: " + ", ".join(f"{counts[s]} {s}" for s in states if counts[s]))
        return "; ".join(parts)

    def next_origin(self, items, previous):
        names = [item.name for item in items if item.task and not item.job and item.name in self.origins]
        if previous in names:
            return names[(names.index(previous) + 1) % len(names)]
        return names[0]


class TreeView(TasksView):
    show_full_name_in_details = True
    BINDINGS = [Binding(key, f"branch('{key}')", show=False) for key in ("right", "left", "space", "e", "c", "p")]

    def __init__(self, *, show_jobs):
        super().__init__(show_jobs=show_jobs)
        self.open_branches: set[str] = set()
        self.tasks = None
        self.focused_path = []
        self.filters = None
        self.before_filters = None

    def active_filters(self):
        browser = cast("StatusBrowser", self.app)
        if browser.statuses or browser.name_query:
            return browser.statuses, browser.name_query

    def capture_navigation(self) -> dict:
        listing = self.query_one(NavigableList)
        path = []
        if listing.highlighted is not None:
            name = self.items[listing.highlighted].name
            path = list(self.hierarchy.path_to_root(name))
        return dict(super().capture_navigation(), path=path, line=listing.highlighted_line)

    async def refresh_contents(self, navigation=None):
        navigation = self.capture_navigation() if navigation is None else navigation
        filters = self.active_filters()
        if filters and not self.filters:
            self.before_filters = self.open_branches, navigation
        elif not filters and self.before_filters is not None:
            self.open_branches, previous = self.before_filters
            if previous is None:
                navigation["initial"] = True
                navigation["path"] = []
            else:
                navigation = previous
            self.before_filters = None
        self.focused_path = navigation["path"]
        await super().refresh_contents(navigation)

    def restore_navigation(self, saved):
        super().restore_navigation(saved)
        listing = self.query_one(NavigableList)
        if saved.get("initial"):
            listing.highlighted = 0 if self.items else None
            self.highlight_match(listing)
            return
        identifier, _, offset = saved["rows"][0]
        if not listing.highlighted_option or listing.highlighted_option.id != identifier:
            # A removed job or Task may have been replaced at exactly the old index.
            rows = {item.name: i for i, item in enumerate(self.items) if not item.job}
            for name in saved["path"]:
                if name in rows:
                    listing.highlighted = rows[name]
                    break
        elif saved["line"] is not None and offset.y:
            # Earlier insertions can shift a Task by several lines at narrow widths.
            delta = listing.highlighted_line - saved["line"]
            listing.scroll_to(y=offset.y + delta, animate=False, immediate=True)
            listing.scroll_to_highlight()

    def prepare_list(self, tasks):
        filters = self.active_filters()
        collapsed = set()
        if filters and filters == self.filters:
            # Keep deliberate collapses, but reveal new paths even when an existing
            # match has simply moved into a newly formed group.
            collapsed = {name for name, children in self.hierarchy.children.items()
                         if children and name not in self.open_branches}
        selected_states = {task["name"]: task["state"] for task in self.snapshot["tasks"]}
        old_groups = self.hierarchy.groups if self.tasks is not None else {}
        self.hierarchy = StatusTree(selected_states, self.snapshot["progress"], tasks,
                                    groups=self.snapshot.get("groups", ()),
                                    sibling_dependencies=self.snapshot.get("sibling_dependencies", {}))
        self.problems = TreeProblems(self.snapshot["tasks"], self.hierarchy)
        self.last_problem = None
        if self.tasks is None:
            matches = (task["name"] for task in self.snapshot["tasks"] if self.show_jobs or task.get("explicit_match"))
            self.open_branches = self.hierarchy.ancestors(matches)
            if filters:
                self.before_filters = self.open_branches, None
        if filters:
            self.open_branches = self.hierarchy.ancestors(tasks) - collapsed
        # A new group may have appeared above the Task or its surviving parent.
        focus = next((name for name in self.focused_path if name in self.hierarchy.children), None)
        if focus:
            self.open_branches.update(self.hierarchy.ancestors([focus]))
        if self.focused_path and self.filters == filters and focus != self.focused_path[0]:
            missing = self.focused_path[0]
            label = old_groups[missing].label if missing in old_groups else missing
            parent = self.hierarchy.groups[focus].label if focus in self.hierarchy.groups else focus or "Tasks"
            browser = cast("StatusBrowser", self.app)
            browser.navigation_notice = f"Item no longer available: {label}; returned to {parent}."
        self.filters = filters
        self.tasks = tasks
        if filters and self.problems.affected.difference(tasks):
            filter_states, query = filters
            if filter_states and query:
                return "Problems hidden. Empty / and f c Enter"
            if filter_states:
                return "Problems hidden. Clear with f c Enter"
            return "Problems hidden. Clear / search"
        if any(task.get("cause") and task["cause"] not in selected_states for task in tasks.values()):
            return "Origin outside selection"

    def footer(self):
        logs = [('l', 'Logs')] if self.show_jobs else []
        return self.shortcut_bar(('Enter', 'Open'), ('←→', 'Branches'), ('↑↓/jk', 'Select'), ('p', 'Problems'),
                                 ('Space', 'Toggle'),
                                 *logs, ('e', 'Expand all'), ('c', 'Collapse all'), ('/', 'Search'), ('f', 'Filter'),
                                 ('r', 'Refresh'), ('g', 'Groups'))

    def task_items(self, tasks, show_keys):
        def branch(parent, depth):
            for name in self.hierarchy.children[parent]:
                task = tasks.get(name)
                marker = ("▾ " if name in self.open_branches else "▸ ") if self.hierarchy.children[name] else "  "
                group = self.hierarchy.groups.get(name)
                problems = self.problems.summary(name, task, name in self.open_branches)
                if group:
                    yield TaskItem(name, group.label, None, group=group, prefix=TreePrefix(depth, marker + "[group] "),
                                   problems=problems)
                else:
                    yield TaskItem(name, name.rpartition("/")[2], task, prefix=TreePrefix(depth, marker),
                                   problems=problems)
                jobs = task["jobs"] if self.show_jobs and task else ()
                rows = [TaskItem(name, job["local"], task, job, prefix=TreePrefix(depth + 1, "  ")) for job in jobs]
                subtree = branch(name, depth + 1) if name in self.open_branches else ()
                yield from bracket_children(rows, subtree)

        yield from branch("", 0)

    def on_option_list_option_selected(self, event):
        if self.items[event.option_index].group:
            self.action_branch("space")

    def action_branch(self, key):
        listing = self.focused
        if not isinstance(listing, OptionList) or listing.highlighted is None:
            return
        item = self.items[listing.highlighted]
        name = item.name
        children = self.hierarchy.children[name]
        if key == "p":
            origins = self.problems.origins.intersection(self.tasks or ())
            if not origins:
                return
            self.open_branches.update(self.hierarchy.ancestors(origins))
        elif key == "e":
            self.open_branches.update(parent for parent, names in self.hierarchy.children.items() if parent and names)
        elif key == "c":
            self.open_branches.clear()
            while parent := self.hierarchy.parents[name]:
                name = parent
        elif item.job:
            if key == "left":
                listing.highlighted = listing.get_option_index(task_id(name))
            return
        elif key == "left" and (not children or name not in self.open_branches):
            parent = self.hierarchy.parents[name]
            if parent:
                listing.highlighted = listing.get_option_index(task_id(parent))
            return
        elif key == "right" and children and name in self.open_branches:
            listing.highlighted = listing.get_option_index(task_id(children[0]))
            return
        elif children:
            self.open_branches.symmetric_difference_update({name})
        else:
            return
        options, columns = self.task_options(self.tasks)
        self.query_one(".list-columns", Static).update(columns)
        listing.set_options(options)
        if key == "p":
            previous = name if not item.job and name == self.last_problem else None
            self.last_problem = self.problems.next_origin(self.items, previous)
            listing.highlighted = listing.get_option_index(task_id(self.last_problem))
            return
        focus = item.identifier if item.name == name else task_id(name)
        listing.highlighted = listing.get_option_index(focus)


class TaskView(BrowserView):
    BINDINGS = [Binding('u', 'reload_history', show=False)]
    DEFAULT_CSS = """
    TaskView .jobs-panel { min-height: 3; max-height: 50%; }
    TaskView .jobs-panel:focus-within { border: round $accent; }
    TaskView #task-content:focus { border-left: wide $accent; }
    TaskView.compact .reason-evidence { max-height: 5; }
    """

    def __init__(self, task, breadcrumb, *, show_name):
        super().__init__(breadcrumb)
        self.observation = task
        self.show_name = show_name or bool(task.get("in_composition"))

    def summary(self):
        task = self.observation
        # A long qualified name can be abbreviated in both list and breadcrumb.
        name = task["name"] + "\n" if self.show_name else ""
        counts = self.snapshot["progress"][task["name"]]
        summary = Text.assemble(
            (name, "bold"),
            ("State:", "bold"), " ", state_text(task["state"]),
            ("\nTargets completed:", "bold"), " ", target_display(counts.completed, counts.total),
            ("\nNext action:", "bold"), f" {task['next_action']}",
        )
        for explanation in counts.unknown_descendants(task["name"]):
            summary.append("\n" + explanation)
        return summary

    def compose(self) -> ComposeResult:
        task = self.observation
        yield self.heading()
        with VerticalScroll(id='task-notices', classes='notice-pane', can_focus=False) as notices:
            notices.display = bool(self.snapshot.get('notices'))
            yield Static(Text(self.snapshot.get('notices', ''), style='yellow'))
        with VimScroll(id="task-content", can_focus=self.show_name):
            with Vertical(classes="detail-panel") as panel:
                panel.border_title = "Task"
                yield Static(self.summary(), id='task-summary')
                yield TaskReason(task, self.snapshot.get('storage'))
            columns = JobColumns(task['jobs'])
            jobs = self.listing([Option(JobPrompt(job, columns), id="job:" + job["name"]) for job in task['jobs']],
                                columns, "Jobs", classes="jobs-panel", list_id='task-jobs')
            jobs.styles.height = len(task['jobs']) + 4
            yield jobs
            self.history = HistoryPanel(task, self.snapshot.get('storage'))
            yield self.history
        yield self.footer()

    def on_mount(self):
        self.set_focus(self.query_one('#task-jobs', OptionList), scroll_visible=False)

    def on_resize(self, event):
        super().on_resize(event)
        self.call_after_refresh(self.scroll_focused_panel)

    def scroll_focused_panel(self):
        if isinstance(self.focused, (OptionList, DataTable)):
            self.focused.parent.scroll_visible(animate=False)

    def footer(self):
        return self.shortcut_bar(('Enter', 'Open'), ('↑↓/jk', 'Select'), ('Tab', 'Switch panel'),
                                 ('u', 'Reload history'), ('←→', 'Scroll history'), ('l', 'Logs'),
                                 ('r', 'Refresh'), ('g', 'Groups'), ('/', 'Search'), ('f', 'Filter'))

    def selection(self):
        if self.focused is self.history.query_one(DataTable):
            return self.history.selection()
        index = self.query_one('#task-jobs', OptionList).highlighted
        jobs = self.observation['jobs']
        return self.observation, jobs[index] if index is not None and index < len(jobs) else None

    def on_option_list_option_selected(self, event):
        if event.option_list.id == 'task-jobs':
            job = self.observation["jobs"][event.option_index]
            self.app.push_screen(JobView(self.observation, job, [*self.breadcrumb, job["local"]]))

    def action_reload_history(self):
        self.history.reload()

    async def refresh_contents(self, navigation=None):
        navigation = self.capture_navigation() if navigation is None else navigation
        self.query_one('.breadcrumb', Static).update(Breadcrumb(self.breadcrumb))
        self.query_one('#task-summary', Static).update(self.summary())
        await self.query_one(TaskReason).update_reason(self.observation, self.snapshot.get('storage'))
        notices = self.query_one('#task-notices')
        notices.display = bool(self.snapshot.get('notices'))
        notices.query_one(Static).update(Text(self.snapshot.get('notices', ''), style='yellow'))
        jobs = self.observation['jobs']
        columns = JobColumns(jobs)
        self.query_one('.jobs-panel .list-columns', Static).update(columns)
        self.query_one('.jobs-panel').styles.height = len(jobs) + 4
        listing = self.query_one('#task-jobs', OptionList)
        listing.clear_options()
        listing.add_options(Option(JobPrompt(job, columns), id='job:' + job['name']) for job in jobs)
        self.app.call_after_refresh(self.restore_navigation, navigation)

    def observe_snapshot(self):
        task = next((task for task in self.snapshot["tasks"] if task["name"] == self.observation["name"]), None)
        if task is None or not self.app.matches(task):
            return False
        self.observation = task
        return True
