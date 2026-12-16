"""Inspect a selected job and choose a log stream."""

from typing import cast

from rich.text import Text
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Vertical, VerticalScroll
from textual.widgets import Static

from gwflow.browser.widgets import BrowserView, middle_name, state_text
from gwflow.display.states import STATE_STYLES


class ValueField(Static):
    """Show a literal field on one line, shortening long values in the middle."""

    DEFAULT_CSS = """
    ValueField { height: 1; }
    """

    def __init__(self, label, value, *, label_width, **kwargs):
        super().__init__(**kwargs)
        self.label, self.value, self.label_width = label, str(value), label_width

    def render(self):
        width = max(1, self.content_size.width - self.label_width - 1)
        return Text.assemble((self.label.ljust(self.label_width), "bold"), " ",
                             middle_name(self.value, width))

    def on_resize(self):
        self.refresh()


class LogField(ValueField, can_focus=True):
    """Select a log stream independently of whether its pathname is truncated."""

    BINDINGS = [Binding("up", "select_stream('stdout')", show=False, priority=True),
                Binding("down", "select_stream('stderr')", show=False, priority=True),
                Binding("k", "select_stream('stdout')", show=False, priority=True),
                Binding("j", "select_stream('stderr')", show=False, priority=True)]

    DEFAULT_CSS = """
    LogField:focus {
        background: $block-cursor-background;
        color: $block-cursor-foreground;
        text-style: bold;
    }
    """

    def __init__(self, stream, path):
        super().__init__(stream, path, label_width=len('stdout') + 1, id='log-' + stream)
        self.stream = stream

    def action_select_stream(self, stream):
        self.screen.set_focus(self.screen.query_one('#log-' + stream, LogField))

    def on_key(self, event):
        if event.key == "enter":
            cast(JobDetailsView, self.screen).open_log(self.stream)
            event.stop()

    def on_click(self, event):
        self.focus()
        cast(JobDetailsView, self.screen).open_log(self.stream)
        event.stop()


class LogsPanel(Vertical):
    """A compact Kind/Path table with one selectable row per log stream."""

    DEFAULT_CSS = """
    LogsPanel LogField { padding: 0 2; }
    LogsPanel:focus-within .list-columns { background-tint: $foreground 5%; }
    """

    def __init__(self, logs):
        super().__init__(classes='detail-panel logs-panel')
        self.logs = logs
        self.border_title = 'Logs'

    def compose(self):
        with Vertical(classes='list-heading'):
            yield Static(Text(f"{'Kind':<7} Path", style='bold'), classes='list-columns')
        for stream in ('stdout', 'stderr'):
            yield LogField(stream, self.logs.get(stream, 'unavailable'))


class JobDetailsView(BrowserView):
    """Shared Job and Logs panels for current and historical submissions."""

    def compose(self) -> ComposeResult:
        yield self.heading()
        yield from self.notices(can_focus=False)
        yield from self.details()
        yield self.footer()

    def details(self):
        job = self.job
        recorded = 'recorded_state' in job
        label = 'Recorded state:' if recorded else 'Observed state:'
        if recorded:
            symbol, style = STATE_STYLES.get(job['observed_state'], ('?', 'yellow'))
            state = Text(f"{symbol} {job['recorded_state']}", style=style)
        else:
            state = state_text(job['observed_state'])
        with VerticalScroll(can_focus=False, classes='job-information'):
            with Vertical(classes="detail-panel") as panel:
                panel.border_title = "Job"
                yield Static(Text.assemble((label, "bold"), " ", state))
                if job["requires_repetition"]:
                    yield Static("Requires repetition for Task progress.")
                for label, value in (("Public job:", job['name']),
                                     ("Submission:", job['submission'] or 'not submitted'),
                                     ("Backend job:", job['backend_id'] if job['backend_id'] is not None else 'unavailable')):
                    yield ValueField(label, value, label_width=len("Observed state:"))
                task, _ = self.selection()
                yield ValueField('Attempt:', (task or {}).get('attempt') or 'not recorded',
                                 label_width=len('Observed state:'))
        yield LogsPanel(job['logs'])

    def footer(self):
        return self.shortcut_bar(('Enter', 'Open'), ('↑↓/jk', 'Select stream'), ('Tab', 'Switch stream'),
                                 ('r', 'Refresh'), ('g', 'Groups'))

    def on_mount(self):
        self.set_focus(self.query_one(LogField))

    def open_log(self, stream):
        task, job = self.selection()
        if task is not None:
            self.app.open_log(task, job, stream, self.breadcrumb)


class JobView(JobDetailsView):
    def __init__(self, job, breadcrumb):
        super().__init__(breadcrumb)
        self.job = job

    def selection(self):
        name = self.job['name'].removesuffix('__' + self.job['local'])
        task = next((task for task in self.snapshot['tasks'] if task['name'] == name), None)
        return task, self.job

    def observe_snapshot(self):
        owner = self.job['name'].removesuffix('__' + self.job['local'])
        job = next((job for task in self.snapshot["tasks"]
                    if task['name'] == owner and self.app.matches(task)
                    for job in task["jobs"]
                    if job["name"] == self.job["name"]), None)
        if job is None:
            return False
        self.job = job
        return True
