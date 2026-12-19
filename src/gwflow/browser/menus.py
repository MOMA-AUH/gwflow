"""Search, filter and explain the current status view."""

from rich.text import Text
from textual.app import ComposeResult
from textual.binding import Binding
from textual.screen import Screen
from textual.widgets import Input, SelectionList, Static

from gwflow.browser.widgets import BrowserView, FilterList, InspectionStatus, Shortcuts, VimScroll, state_text
from gwflow.reports.task_status import STATES


class HelpView(BrowserView):
    def __init__(self, *, tree):
        super().__init__(["Keyboard reference"])
        self.show_tree_keys = tree

    def compose(self) -> ComposeResult:
        yield self.heading()
        with VimScroll():
            if self.show_tree_keys:
                yield Static("Right expands or selects the first child. Left collapses or selects the parent.\n"
                             "Space toggles a branch. Press e to expand all or c to collapse all.\n"
                             "Enter opens Task details or toggles a sibling group.\n"
                             "Press p to reveal and cycle through originating problems within the filters.\n"
                             "Clear search and state filters to restore your previous expansion.")
            else:
                yield Static("In Groups, Enter opens a group within the selection. Start status with --tree to browse branches.")
            yield Static("Up/Down or j/k: select a row or scroll\nEnter: open a row or activate a control\n"
                         "Esc: close help or go back; stay at the root\n"
                         "Home/End: first/last row or beginning/end of details\nPage Up/Page Down: page through rows or details\n"
                         "Tab/Shift+Tab: move between controls and expandable sections\n"
                         "g: grouped summary within the original selection\n?: keyboard reference\nq: quit\n"
                         "In Task details, Tab switches Jobs/History; Enter opens a job or historical logs.\n"
                         "l: choose stdout/stderr for the selected job or historical submission\n"
                         "In Job details, use Up/Down or j/k and Enter to open a log; l is disabled.\n"
                         "u: reload the current log/history; status age stays unchanged\n"
                         "F: toggle live/manual log mode (starts manual; live checks about once per second)\n"
                         "Scrolling upward or Home switches to manual; F enables live mode. End does not enable it.\n"
                         "Leaving the log, including opening help, switches to manual and stops retries.\n"
                         "In logs, Page Up/Down scroll then read adjacent bounded portions; Home/End jump to first/latest.\n"
                         "w: toggle log wrapping (starts off); Left/Right scroll unwrapped lines.\n"
                         "Tab switches between log information and content.\n"
                         "Up/Down or j/k scroll log information and content; k pauses live following like Up.\n"
                         "In History, Left/Right scroll horizontally; Home/End go to the horizontal edges.\n"
                         "In search, Enter applies and Esc cancels; shortcut letters, including j and k, enter text.\n"
                         "In state filters, j/k move like Up/Down; Space toggles, Enter applies, c clears, and Esc cancels.\n"
                         "/: literal Task-name search (ignores case)\nf: filter primary Task states\nr: inspect again\n"
                         "Ctrl+C: interrupt\n\nTask/job details use captured observations. "
                         "Logs/history read only the requested saved evidence. No workflow operations are executed here.")
            yield Static("Original Task selectors: " + ", ".join(self.app.selectors or ("all Tasks",)),
                         markup=False)
            yield Static("Task state filter: " + ", ".join(self.app.statuses or ("all",)),
                         markup=False)
            yield Static("Task name search: " + (self.app.name_query or "none"), markup=False)
            if self.app.navigation_notice:
                yield Static(self.app.navigation_notice, markup=False)
            with self.section("Inspection output and diagnostics"):
                yield Static(Text.from_ansi(self.snapshot.get("inspection_output", "") + "\n" +
                                           self.snapshot.get("inspection_diagnostics", "")))
        yield self.footer()

    def footer(self):
        return self.shortcut_bar(('↑↓/jk', 'Scroll'), ('Tab', 'Controls'), ('Enter', 'Toggle details'),
                                 ('g', 'Groups'), back='Close', show_help=False)


class SearchView(Screen):
    BINDINGS = [Binding("escape", "cancel", show=False)]

    def compose(self) -> ComposeResult:
        yield Static("Search Task names", classes="breadcrumb")
        yield InspectionStatus()
        yield Input(self.app.name_query, placeholder="Literal text; ignores case")
        yield Static('Empty search: all selected Tasks', markup=False)
        yield Static(Shortcuts(('Enter', 'Apply'), back='Cancel', show_help=False, show_quit=False), classes='shortcuts')

    def on_mount(self):
        self.query_one(Input).focus()

    def action_cancel(self):
        self.app.pop_screen()

    async def on_input_submitted(self, event):
        browser = self.app
        browser.name_query = event.value
        self.app.pop_screen()
        await browser.update_views()
        event.stop()


class StateFilterView(Screen):
    BINDINGS = [Binding("escape", "cancel", show=False),
                Binding("enter", "apply", show=False, priority=True), Binding("c", "clear", show=False)]

    def check_action(self, action, parameters):
        if action == "apply":
            return isinstance(self.focused, SelectionList)
        return True

    def compose(self) -> ComposeResult:
        yield Static("Filter Task states", classes="breadcrumb")
        yield InspectionStatus()
        yield FilterList(*((state_text(state), state, state in self.app.statuses)
                           for state in STATES), classes="listing")
        yield Static('No choices means all states', markup=False)
        yield Static(Shortcuts(('Enter', 'Apply'), ('Space', 'Toggle'), ('↑↓/jk', 'Select'), ('c', 'Clear'),
                              back='Cancel', show_quit=False), classes='shortcuts')

    def on_mount(self):
        self.query_one(SelectionList).focus()

    def action_cancel(self):
        self.app.pop_screen()

    def action_clear(self):
        self.query_one(SelectionList).deselect_all()

    async def action_apply(self):
        browser = self.app
        browser.statuses = tuple(self.query_one(SelectionList).selected)
        self.app.pop_screen()
        await browser.update_views()


class ResizeView(Screen):
    def compose(self) -> ComposeResult:
        yield Static("Terminal too small. Resize to at least 40 × 12.", markup=False)
        yield Static(Shortcuts(show_help=False), classes='shortcuts')
