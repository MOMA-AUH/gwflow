"""Browse groups, Tasks and their current jobs."""

from collections import Counter
from dataclasses import dataclass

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
    GroupPrompt,
    JobColumns,
    JobPrompt,
    ProgressColumns,
    TaskPrompt,
    VimScroll,
    job_state_text,
    state_text,
    task_summary,
)
from gwflow.display.progress import progress_display
from gwflow.reports.task_status import ACTIVE, ancestor_context, ancestor_names, task_children


class GroupsView(BrowserView):
    def __init__(self):
        super().__init__(["Groups"])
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
        for group in self.snapshot["groups"]:
            members = [tasks[name] for name in group["members"]]
            matching = sum(self.app.matches(task) for task in members)
            if not matching:
                continue
            self.groups.append(group)
            counts = Counter("active" if task["state"] in ACTIVE else task["state"] for task in members)
            options.append(Option(GroupPrompt(group["label"], counts, len(members),
                                              matching if (self.app.statuses or
                                                           self.app.name_query) else None,
                                              columns),
                                  id="group:" + group["key"]))
        yield self.listing(options, columns, "Groups")
        yield self.footer()

    def on_mount(self):
        self.set_focus(self.query_one(OptionList))

    def on_option_list_option_selected(self, event):
        group = self.groups[event.option_index]
        self.app.push_screen(TasksView(group["members"], [*self.breadcrumb, group["label"]], group["label"],
                                       group_key=group["key"]))


@dataclass
class TaskItem:
    name: str
    label: str
    task: dict | None
    job: dict | None = None


class TasksView(BrowserView):
    def __init__(self, members=None, breadcrumb=None, group=None, *, expanded=False, group_key=None):
        super().__init__(breadcrumb or ["Tasks"])
        self.members, self.group, self.expanded = members, group, expanded
        self.group_key = group_key
        self.items = []

    def prepare_list(self, tasks):
        if self.group is None:
            return ancestor_context(tasks)

    def task_items(self, tasks, show_keys):
        for name, task in tasks.items():
            label = (task.get('instance_key', name) or '(no key)') if show_keys else name
            yield TaskItem(name, label, task)
            if self.expanded:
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
        columns = ProgressColumns(max((cell_len(item.label) for item in self.items), default=8),
                                  max((len(f"{counts.completed}/{counts.total}") for counts in progress), default=3),
                                  progress_label="Progress", state_width=max(states, default=5),
                                  name_label="Instance" if show_keys else "Name",
                                  detail_width=max((cell_len(task_summary(task['detail'])) for task in visible), default=0))
        options = []
        for item in self.items:
            if item.job:
                options.append(Option(JobPrompt(item.job, columns, item.label), id="job:" + item.job["name"]))
            elif item.task is None:
                options.append(Option(Text(item.label + " (context)", style="dim"), id="task:" + item.name))
            else:
                counts = self.snapshot["progress"][item.name]
                row = dict(item.task, completed=counts.completed, total=counts.total)
                options.append(Option(TaskPrompt(row, columns, item.label), id="task:" + item.name))
        return options, columns

    def on_mount(self):
        listing = self.query_one(OptionList)
        self.set_focus(listing)
        if self.group is None:
            for index, item in enumerate(self.items):
                if item.task and item.job is None and item.task.get("explicit_match"):
                    listing.highlighted = index
                    break

    def footer(self):
        logs = [('l', 'Logs')] if self.expanded else []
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
        self.app.push_screen(TaskView(task, breadcrumb) if job is None
                             else JobView(task, job, [*breadcrumb, job["local"]]))


class TreeView(TasksView):
    BINDINGS = [Binding(key, f"branch('{key}')", show=False) for key in ("right", "left", "space", "e", "c")]

    def __init__(self, *, expanded):
        super().__init__(expanded=expanded)
        self.opened: set[str] = set()
        self.tasks = None

    def prepare_list(self, tasks):
        self.child_names = task_children(tasks)
        if self.tasks is None:
            self.opened = ancestor_names(name for name, task in tasks.items()
                                         if self.expanded or task.get("explicit_match"))
        self.tasks = tasks

    def footer(self):
        logs = [('l', 'Logs')] if self.expanded else []
        return self.shortcut_bar(('Enter', 'Open'), ('←→', 'Branches'), ('↑↓/jk', 'Select'), ('Space', 'Toggle'),
                                 *logs, ('e', 'Expand all'), ('c', 'Collapse all'), ('/', 'Search'), ('f', 'Filter'),
                                 ('r', 'Refresh'), ('g', 'Groups'))

    def task_items(self, tasks, show_keys):
        def branch(parent, indent):
            for name in self.child_names[parent]:
                task = tasks.get(name)
                marker = ("▾ " if name in self.opened else "▸ ") if self.child_names[name] else "  "
                yield TaskItem(name, indent + marker + name.rpartition("/")[2], task)
                jobs = task["jobs"] if self.expanded and task else []
                for job in jobs[:-1]:
                    yield TaskItem(name, indent + "    " + job["local"], task, job)
                if name in self.opened:
                    yield from branch(name, indent + "  ")
                if jobs:
                    yield TaskItem(name, indent + "    " + jobs[-1]["local"], task, jobs[-1])

        yield from branch("", "")

    def action_branch(self, key):
        listing = self.focused
        if not isinstance(listing, OptionList) or listing.highlighted is None:
            return
        item = self.items[listing.highlighted]
        name = item.name
        children = self.child_names[name]
        if key == "e":
            self.opened.update(parent for parent, names in self.child_names.items() if parent and names)
        elif key == "c":
            self.opened.clear()
            name = name.partition("/")[0]
        elif item.job:
            if key == "left":
                listing.highlighted = listing.get_option_index("task:" + name)
            return
        elif key == "left" and (not children or name not in self.opened):
            parent = name.rpartition("/")[0]
            if parent:
                listing.highlighted = listing.get_option_index("task:" + parent)
            return
        elif key == "right" and children and name in self.opened:
            listing.highlighted = listing.get_option_index("task:" + children[0])
            return
        elif children:
            self.opened.symmetric_difference_update({name})
        else:
            return
        options, columns = self.task_options(self.tasks)
        self.query_one(".list-columns", Static).update(columns)
        listing.set_options(options)
        focus = "job:" + item.job["name"] if item.job and item.name == name else "task:" + name
        listing.highlighted = listing.get_option_index(focus)


class TaskView(BrowserView):
    BINDINGS = [Binding('u', 'reload_history', show=False)]
    DEFAULT_CSS = """
    TaskView .jobs-panel { min-height: 3; max-height: 50%; }
    TaskView .jobs-panel:focus-within { border: round $accent; }
    TaskView #task-content:focus { border-left: wide $accent; }
    TaskView.compact .reason-evidence { max-height: 5; }
    """

    def __init__(self, task, breadcrumb):
        super().__init__(breadcrumb)
        self.observation = task

    def summary(self):
        task = self.observation
        # A long qualified name can be abbreviated in both list and breadcrumb.
        name = task["name"] + "\n" if task.get("in_composition") else ""
        summary = Text.assemble(
            (name, "bold"),
            ("State:", "bold"), " ", state_text(task["state"]),
            ("\nJobs completed:", "bold"), " ", progress_display(task['completed'], task['total']),
            ("\nNext action:", "bold"), f" {task['next_action']}",
        )
        counts = self.snapshot["progress"][task["name"]]
        for explanation in counts.unknown_descendants(task["name"]):
            summary.append("\n" + explanation)
        return summary

    def compose(self) -> ComposeResult:
        task = self.observation
        yield self.heading()
        with VerticalScroll(id='task-notices', classes='notice-pane', can_focus=False) as notices:
            notices.display = bool(self.snapshot.get('notices'))
            yield Static(Text(self.snapshot.get('notices', ''), style='yellow'))
        with VimScroll(id="task-content", can_focus=bool(task.get("in_composition"))):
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
