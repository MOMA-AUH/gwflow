"""Browse groups, Tasks and their current jobs."""

from collections import Counter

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
from gwflow.reports.task_status import ACTIVE, ancestor_context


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


class TasksView(BrowserView):
    def __init__(self, members=None, breadcrumb=None, group=None, *, expanded=False, group_key=None):
        super().__init__(breadcrumb or ["Tasks"])
        self.members, self.group, self.expanded = members, group, expanded
        self.group_key = group_key
        self.items = []

    def compose(self) -> ComposeResult:
        self.items = []
        yield self.heading()
        yield self.scope()
        yield from self.notices()
        tasks = [task for task in self.snapshot['tasks'] if self.app.matches(task)
                 and (self.members is None or task['name'] in self.members)]
        if self.group is None and (context := ancestor_context(task['name'] for task in tasks)):
            yield Static(Text(context, style="dim", no_wrap=True))
        # Instance keys are captured from naming metadata: neither a qualified
        # group label nor splitting a name on '__' reliably identifies the key.
        # Children of different parents can have the same local name and key.
        show_keys = self.group is not None and not any(map(is_child_name, self.members))
        names = [(task.get('instance_key', task['name']) or '(no key)') if show_keys
                 else task['name'] for task in tasks]
        states = [state_text(task['state']).cell_len for task in tasks]
        if self.expanded:
            states.extend(job_state_text(job).cell_len for task in tasks for job in task['jobs'])
        name_widths = [cell_len(name) for name in names]
        if self.expanded:
            name_widths.extend(cell_len(job['local']) + 2 for task in tasks for job in task['jobs'])
        progress = [self.snapshot["progress"][task["name"]] for task in tasks]
        columns = ProgressColumns(max(name_widths, default=8),
                                  max((len(f"{counts.completed}/{counts.total}") for counts in progress), default=3),
                                  progress_label="Progress", state_width=max(states, default=5),
                                  name_label="Instance" if show_keys else "Name",
                                  detail_width=max((cell_len(task_summary(task['detail'])) for task in tasks), default=0))
        options = []
        for task, name, counts in zip(tasks, names, progress, strict=True):
            row = dict(task, completed=counts.completed, total=counts.total)
            options.append(Option(TaskPrompt(row, columns, name), id="task:" + task["name"]))
            self.items.append((task, None))
            if self.expanded:
                for job in task["jobs"]:
                    options.append(Option(JobPrompt(job, columns), id="job:" + job["name"]))
                    self.items.append((task, job))
        yield self.listing(options, columns, self.group if self.group is not None else "Selected Tasks")
        yield self.footer()

    def on_mount(self):
        listing = self.query_one(OptionList)
        self.set_focus(listing)
        if self.group is None:
            for index, (task, job) in enumerate(self.items):
                if job is None and task.get("explicit_match"):
                    listing.highlighted = index
                    break

    def footer(self):
        logs = [('l', 'Logs')] if self.expanded else []
        return self.shortcut_bar(('Enter', 'Open'), ('↑↓/jk', 'Select'), *logs, ('/', 'Search'),
                                 ('f', 'Filter'), ('r', 'Refresh'), ('g', 'Groups'))

    def selection(self):
        index = self.query_one(OptionList).highlighted
        return self.items[index] if index is not None and index < len(self.items) else (None, None)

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
        task, job = self.items[event.option_index]
        breadcrumb = [*self.breadcrumb, task["name"]]
        self.app.push_screen(TaskView(task, breadcrumb) if job is None
                             else JobView(task, job, [*breadcrumb, job["local"]]))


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
