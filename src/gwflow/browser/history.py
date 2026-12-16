"""Browse recorded submissions without changing the current observation."""

from rich.segment import Segment
from rich.text import Text
from textual.binding import Binding
from textual.containers import Vertical
from textual.strip import Strip
from textual.widgets import DataTable, Static

from gwflow.browser.job_details import JobDetailsView
from gwflow.browser.log_reader import ReadOperation
from gwflow.browser.log_view import PinnedView
from gwflow.display.states import STATE_STYLES


class HistoricalJobView(PinnedView, JobDetailsView):
    """Use the common job layout while keeping the selected historical identity."""

    def __init__(self, task, job, breadcrumb):
        super().__init__(task, [*breadcrumb, job['local']], job)

    def compose(self):
        yield self.heading()
        yield self.context()
        yield from self.details()
        yield self.footer()

    def selection(self):
        return self.observation, self.job


class HistoryTable(DataTable):
    """Keep a thin separator below the headings while either axis scrolls."""

    BINDINGS = [Binding("j", "cursor_down", show=False), Binding("k", "cursor_up", show=False)]

    COMPONENT_CLASSES = {'history-header-rule'}
    DEFAULT_CSS = """
    HistoryTable > .history-header-rule { color: $foreground 20%; }
    """

    def render_line(self, y):
        if self.show_header and y == self.header_height - 1:
            return Strip([Segment('─' * self.size.width, self.get_component_rich_style('history-header-rule'))])
        return super().render_line(y)


class HistoryPanel(Vertical):
    """Read earlier submissions independently of the Task's status snapshot."""

    DEFAULT_CSS = """
    HistoryPanel { height: 1fr; min-height: 6; margin-top: 1; border: round $foreground 25%; }
    HistoryPanel:focus-within { border: round $accent; }
    HistoryPanel #history-status { height: auto; max-height: 3; margin: 0 1; }
    HistoryPanel #history-jobs { height: 1fr; border: none; padding: 0 1; scrollbar-size-horizontal: 1; }
    .compact HistoryPanel { min-height: 6; margin-top: 0; }
    .compact HistoryPanel #history-status { display: none; }
    """

    def __init__(self, task, storage):
        super().__init__(id='history-panel')
        self.task_name = task['name']
        self.storage = storage
        self.operation = None
        self.result = {}
        self.records = {}
        self.border_title = 'History'
        self.border_subtitle = 'Recorded evidence · ←→ scroll'

    def compose(self):
        yield Static('Reading history...', id='history-status')
        table = HistoryTable(id='history-jobs', cursor_type='row', zebra_stripes=True, header_height=2,
                             cursor_foreground_priority='renderable')
        table.add_columns('Job', 'Recorded state', 'History', 'Attempt', 'Submission')
        table.add_row(Text('Reading history...'), '', '', '', '')
        yield table

    def on_mount(self):
        self.reload()
        self.read_timer = self.set_interval(0.05, self.read_progress)

    def reload(self):
        if self.storage is None:
            self.query_one('#history-status', Static).update('History unavailable.')
            self.query_one(DataTable).clear().add_row(Text('History unavailable.'), '', '', '', '')
        elif self.operation is None:
            self.operation = ReadOperation({'kind': 'history', 'storage': self.storage, 'task': self.task_name})
            status = self.query_one('#history-status', Static)
            status.update('Reading history...')
            status.display = True

    def read_progress(self):
        if self.operation is None or not self.operation.completed():
            return
        try:
            result = self.operation.outcome()
        finally:
            self.operation.close()
            self.operation = None
        table = self.query_one(DataTable)
        if 'error' in result:
            status = self.query_one('#history-status', Static)
            status.update(Text(result['error'], style='yellow'))
            status.display = True
            if not self.result:
                table.clear().add_row(Text(result['error'], style='yellow'), '', '', '', '')
            return
        selected = table.ordered_rows[table.cursor_row].key.value if table.row_count else None
        position = table.scroll_offset
        self.result = result
        self.records = {}
        table.clear()
        for group in result['groups']:
            category = Text('Earlier submission', style='cyan') if group['kind'] == 'retries' else Text('Previous attempt', style='magenta')
            if not group['jobs']:
                table.add_row(Text('No recorded submissions'), '', category, Text(group['attempt']), '',
                              key='empty:' + group['attempt'])
            for job in group['jobs']:
                self.records[job['submission']] = (dict(name=self.task_name, attempt=group['attempt']), job)
                symbol, style = STATE_STYLES.get(job['state'], ('?', 'yellow'))
                state = Text(f"{symbol} {job['recorded_state']}", style=style)
                table.add_row(Text(job['local']), state, category, Text(group['attempt']), Text(job['submission']),
                              key=job['submission'])
        if not table.row_count:
            table.add_row(Text('No earlier submissions.'), '', '', '', '')
        self.query_one('#history-status', Static).display = False
        indices = {row.key.value: index for index, row in enumerate(table.ordered_rows)}
        if selected is not None and selected in indices:
            table.move_cursor(row=indices[selected], scroll=False)
            self.call_after_refresh(table.scroll_to, position.x, position.y, animate=False)
        else:
            table.move_cursor(row=0)

    def selection(self):
        table = self.query_one(DataTable)
        key = table.ordered_rows[table.cursor_row].key.value if table.row_count else None
        return self.records.get(key, (None, None))

    def on_data_table_row_selected(self, event):
        event.stop()
        task, job = self.selection()
        if task is not None and job is not None:
            self.app.push_screen(HistoricalJobView(task, job, self.screen.breadcrumb))

    def on_unmount(self):
        self.read_timer.stop()
        if self.operation is not None:
            self.operation.close()
            self.operation = None
