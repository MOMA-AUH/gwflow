"""Keyboard status browsing over a snapshot acquired by an owned process."""

import json
import time
from typing import cast

import click
from rich.cells import cell_len
from rich.spinner import Spinner
from rich.text import Text
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.filter import Monochrome, NoColor
from textual.widgets import OptionList, Static

from gwflow.browser.history import HistoricalJobView
from gwflow.browser.job_details import JobDetailsView
from gwflow.browser.log_view import LogView, StreamChooser
from gwflow.browser.menus import HelpView, ResizeView, SearchView, StateFilterView
from gwflow.browser.task_views import GroupsView, TasksView, TreeView
from gwflow.browser.widgets import BrowserView, ErrorView, InspectionStatus, Shortcuts
from gwflow.display.diagnostics import error_message
from gwflow.display.progress import progress_display
from gwflow.reports.task_status import TaskProgress, status_view, subtree_progress
from gwflow.supervision.inspection_client import InspectionProcess


class Inspection(InspectionProcess):
    def __init__(self, arguments):
        super().__init__(arguments)
        self.spinner = Spinner("dots")

    def progress(self, width):
        try:
            state = json.loads(self.result.with_suffix('.activity.json').read_text())
        except FileNotFoundError:
            state = dict(phase=self.phase(), total=None)
        state = state or dict(phase="Finalizing inspection...", total=None)
        if state['total'] is None:
            self.spinner.update(text=state['phase'])
            return self.spinner.render(time.monotonic())
        label = state['phase'].rstrip('.') + ': '
        fraction = f"{state['completed']}/{state['total']}"
        available = width - cell_len(label) - len(fraction) - 3
        separator = '' if available >= 3 else '\n'
        bar_width = min(14, available if available >= 3 else width - len(fraction) - 3)
        return Text(label + separator) + progress_display(state['completed'], state['total'], max(3, bar_width))


class StatusBrowser(App[int]):
    CSS = """
    Screen { layout: vertical; }
    .view-heading { height: auto; margin-bottom: 1; }
    #breadcrumb, .breadcrumb { height: auto; text-style: bold; color: cyan; }
    #activity { height: auto; }
    #rows, .listing { height: 1fr; border: none; }
    .listing-panel { height: 1fr; margin-top: 1; border: round $foreground 25%; }
    .list-heading { height: auto; margin: 0 1; border-bottom: solid $foreground 20%; }
    .list-columns {
        height: auto; padding: 0 4 0 1;
        background: $panel; color: $foreground; text-style: bold;
    }
    .listing-panel:focus-within .list-columns { background-tint: $foreground 5%; }
    .table-list { padding: 0 1 0 2; scrollbar-gutter: stable; scrollbar-size-vertical: 2; }
    .table-list > .option-list--option { padding: 0; }
    .table-list:focus > .option-list--option-highlighted { text-style: bold; }
    .detail-panel { height: auto; margin-bottom: 1; padding: 0 2; border: round $foreground 25%; }
    .job-information { height: 1fr; max-height: 9; }
    .logs-panel { padding: 0; }
    .jobs-panel { height: 1fr; min-height: 8; }
    .compact .view-heading { margin-bottom: 0; }
    .compact .listing-panel { margin-top: 0; border: none; }
    .compact .list-heading { display: none; }
    .compact .logs-panel .list-heading { display: block; }
    .compact .table-list { padding: 0 1; }
    .compact .detail-panel { margin-bottom: 0; padding: 0; border: none; }
    .compact .jobs-panel { min-height: 3; }
    .notice-pane { height: auto; min-height: 2; max-height: 25%; border-left: wide yellow; }
    .compact .notice-pane { height: 1; min-height: 1; max-height: 1; }
    #shortcuts, .shortcuts { height: 1; dock: bottom; }
    """
    BINDINGS = [Binding("q", "quit", "Quit"), Binding("ctrl+c", "interrupt", show=False, priority=True),
                Binding("g", "groups", "Groups"), Binding("r", "refresh", "Refresh"),
                Binding("l", "logs", "Logs"),
                Binding("slash", "search", "Search"), Binding("f", "filter", "Filter"),
                Binding("question_mark", "help", "Help")]

    def __init__(self, arguments, *, selectors=(), statuses=(), details=False, grouped=False, tree=False):
        super().__init__()
        self.no_color = False
        self.arguments = arguments
        self.selectors, self.statuses, self.details = selectors, statuses, details
        self.grouped = grouped
        self.tree_view = tree
        self.name_query = ""
        self.inspection = None
        self.snapshot: dict | None = None
        self.failure = ""
        self.navigation_notice = ""
        self.last_result = 1
        self.captured_output = ""
        self.interrupted = False
        self.too_small = False

    def get_line_filters(self):
        return [item for item in super().get_line_filters() if not isinstance(item, (NoColor, Monochrome))]

    def matches(self, task):
        return ((not self.statuses or task["state"] in self.statuses)
                and self.name_query.casefold() in task["name"].casefold())

    def compose(self) -> ComposeResult:
        yield Static("Status", id="breadcrumb")
        yield Static("Loading workflow...", id="activity")
        yield OptionList(id="rows")
        yield Static(Shortcuts(show_help=False), id="shortcuts")

    def on_mount(self):
        self.action_refresh()
        self.set_interval(0.1, self.inspect_progress)

    def action_refresh(self):
        if self.inspection is None:
            if self.snapshot is None:
                while len(self.screen_stack) > 1:
                    self.pop_screen()
                if self.too_small:
                    self.push_screen(ResizeView())
            self.inspection = Inspection(self.arguments)

    def on_resize(self, event):
        too_small = event.size.width < 40 or event.size.height < 12
        if too_small == self.too_small:
            return
        self.too_small = too_small
        if too_small:
            self.push_screen(ResizeView())
        elif isinstance(self.screen, ResizeView):
            self.pop_screen()

    def show_snapshot_view(self, view):
        if isinstance(self.screen, ResizeView):
            self.pop_screen()
        self.push_screen(view)
        if self.too_small:
            self.push_screen(ResizeView())

    def update_inspection_status(self):
        for screen in self.screen_stack:
            for status in screen.query(InspectionStatus):
                status.update_status()

    async def inspect_progress(self):
        self.update_inspection_status()
        if self.inspection is None:
            return
        elapsed = int(time.monotonic() - self.inspection.started)
        self.screen_stack[0].query_one("#activity", Static).update(
            self.inspection.progress(self.size.width) + f"\n{elapsed}s elapsed")
        if not self.inspection.completed():
            return
        try:
            snapshot, failure, output = self.inspection.outcome()
        finally:
            self.inspection.close()
            self.inspection = None
        await self.accept_inspection(snapshot, failure, output)

    async def accept_inspection(self, snapshot, failure="", output=""):
        """Install one completed observation, retaining the previous one on failure."""
        self.failure, self.captured_output = failure, output
        self.last_result = 0 if snapshot is not None else 1
        if snapshot is None and self.snapshot is not None:
            for screen in self.screen_stack:
                if isinstance(screen, ErrorView):
                    screen.failure, screen.output = failure, output
                    await screen.refresh_contents()
            self.update_inspection_status()
            return
        previous = self.snapshot
        self.snapshot = snapshot
        if snapshot is not None:
            snapshot["progress"] = subtree_progress(
                TaskProgress(name=task["name"], completed=task["completed"], total=task["total"], detail=task["detail"])
                for task in snapshot["tasks"])
        if previous is not None and snapshot is not None:
            self.navigation_notice = ""
            await self.update_views()
            return
        while len(self.screen_stack) > 1:
            self.pop_screen()
        if self.snapshot is None:
            self.show_snapshot_view(ErrorView(self.failure, self.captured_output))
            return
        view = status_view(self.selectors, has_composites=self.snapshot.get("has_composites", False),
                           tree=self.tree_view, grouped=self.grouped, details=self.details)
        if view == "tree":
            self.show_snapshot_view(TreeView(show_jobs=self.details))
        elif view == "groups":
            self.show_snapshot_view(GroupsView(explicit=self.grouped))
        else:
            self.show_snapshot_view(TasksView(show_jobs=self.details))

    async def update_views(self):
        """Reconcile navigation with the current captured selection and filters."""
        with self.batch_update():
            renamed_paths = []
            views = list(self.screen_stack)[1:]
            for index, screen in enumerate(views):
                if not isinstance(screen, BrowserView):
                    continue
                for old, new in renamed_paths:
                    if screen.breadcrumb[:len(old)] == old:
                        screen.breadcrumb = [*new, *screen.breadcrumb[len(old):]]
                old_path = list(screen.breadcrumb)
                navigation = screen.capture_navigation()
                screen.available = not isinstance(screen, ErrorView) and screen.observe_snapshot()
                if not screen.available:
                    if any(isinstance(child, BrowserView) and child.pinned for child in views[index + 1:]):
                        continue
                    while screen in self.screen_stack:
                        self.pop_screen()
                    if not isinstance(screen, ErrorView):
                        parent = cast(BrowserView, self.screen).breadcrumb[-1]
                        self.navigation_notice = (f"Item no longer available: {screen.breadcrumb[-1]}; "
                                                  f"returned to {parent}.")
                    break
                if screen.breadcrumb != old_path:
                    renamed_paths.append((old_path, list(screen.breadcrumb)))
                await screen.refresh_contents(navigation)
        if self.too_small and not isinstance(self.screen, ResizeView):
            self.push_screen(ResizeView())
        self.update_inspection_status()

    def action_search(self):
        if not self.too_small and self.snapshot is not None and not isinstance(self.screen, SearchView):
            self.open_menu(SearchView())

    def open_log(self, task, job, stream, breadcrumb):
        self.push_screen(LogView(task, job, stream, breadcrumb))

    def action_logs(self):
        if isinstance(self.screen, JobDetailsView):
            return
        if not self.too_small and isinstance(self.screen, BrowserView):
            task, job = self.screen.selection()
            if task is not None and job is not None:
                if 'recorded_state' in job:
                    self.push_screen(HistoricalJobView(task, job, self.screen.breadcrumb))
                else:
                    self.push_screen(StreamChooser(task, job, self.screen.breadcrumb))

    def action_filter(self):
        if not self.too_small and self.snapshot is not None and not isinstance(self.screen, StateFilterView):
            self.open_menu(StateFilterView())

    def open_menu(self, view):
        if isinstance(self.screen, (HelpView, SearchView, StateFilterView, ErrorView)):
            self.switch_screen(view)
        else:
            self.push_screen(view)

    async def action_back(self):
        if not self.too_small and len(self.screen_stack) > 2:
            await self.pop_screen()
            if isinstance(self.screen, BrowserView) and not self.screen.available:
                await self.update_views()

    def action_groups(self):
        if not self.too_small and self.snapshot is not None:
            while len(self.screen_stack) > 2:
                self.pop_screen()
            self.switch_screen(GroupsView())

    def action_help(self):
        if not self.too_small and self.snapshot is not None and not isinstance(self.screen, HelpView):
            self.open_menu(HelpView(tree=isinstance(self.screen, TreeView)))

    def action_quit(self):
        self.exit(self.last_result)

    def action_interrupt(self):
        self.interrupted = True
        self.action_quit()

    def close_inspection(self):
        if self.inspection is not None:
            self.inspection.close()
            self.inspection = None

    def _handle_exception(self, error):
        self.last_result = 1
        self.failure = error_message(error, "Interactive status")
        super()._handle_exception(error)


def run_browser(ctx, selectors, statuses, details, *, grouped=False, tree=False):
    options = ctx.inspection_options()
    root = click.get_current_context().find_root()
    if root.get_parameter_source("verbose") == click.core.ParameterSource.COMMANDLINE:
        options.extend(("--verbose", root.params["verbose"]))
    arguments = options, selectors
    app = StatusBrowser(arguments, selectors=selectors, statuses=statuses, details=details, grouped=grouped, tree=tree)
    try:
        result = app.run()
    finally:
        app.close_inspection()
    if app.interrupted:
        raise KeyboardInterrupt
    if app.failure:
        click.echo(app.failure, err=True, color=False)
    return app.return_code or result or 0
