"""Compact waiting observations on stderr, with a live terminal view."""

import os
import sys
from contextlib import nullcontext

import click
from rich.console import Console, Group
from rich.live import Live
from rich.table import Table
from rich.text import Text

from gwflow.display.progress import target_display
from gwflow.display.states import STATE_STYLES
from gwflow.display.terminal import supports_decoration
from gwflow.reports.task_status import snapshot_progress


class WaitReport:
    def __init__(self):
        self.console = Console(file=sys.stderr, no_color=bool(os.getenv('NO_COLOR')),
                               markup=False, highlight=False)
        self.rows = []
        self.previous = {}
        self.scheduler_errors = []
        self.phase = 'Inspecting workflow...'
        self.display = (Live(self, console=self.console, auto_refresh=False,
                             redirect_stdout=False, redirect_stderr=False)
                        if supports_decoration(sys.stderr) else None)

    def live(self):
        return self.display or nullcontext()

    def show(self, phase, rows):
        if self.display and (phase, rows) != (self.phase, self.rows):
            self.phase, self.rows = phase, rows
            self.display.refresh()

    def __rich__(self):
        table = Table.grid(padding=(0, 2))
        largest_total = max((total for _, _, _, total, _ in self.rows), default=0)
        fraction_width = len(f"{largest_total}/{largest_total}")
        for name, state, completed, total, detail in self.rows:
            icon, style = STATE_STYLES[state]
            table.add_row(Text(name), Text(f"{icon} {state}", style=style),
                          target_display(completed, total, width=10, fraction_width=fraction_width),
                          Text(detail))
        return Group(Text(self.phase, style='dim'), table)

    def scheduler_status(self, errors):
        if errors == self.scheduler_errors:
            return
        if errors:
            self.message('Scheduler unavailable; current job states are unavailable: ' + '; '.join(errors))
        else:
            self.message('Scheduler observations recovered.')
        self.scheduler_errors = errors

    def update(self, tasks):
        if self.display:
            complete = sum(task['complete'] for task in tasks)
            progress = snapshot_progress(tasks)
            rows = []
            for task in tasks:
                counts = progress[task['name']]
                rows.append((task['name'], task['state'], counts.completed, counts.total,
                             '' if task['routine'] else task['detail']))
            self.show(f"Waiting · {complete}/{len(tasks)} Tasks complete", rows)
        for task in tasks:
            # Routine scheduler churn belongs in the live progress, not the log.
            detail = '' if task['routine'] else task['reason']
            message = f"{task['name']}: {task['state']}" + (f"; {detail}" if detail else '')
            if self.previous.get(task['name']) != message:
                if not self.display or not task['routine']:
                    self.message(message)
                self.previous[task['name']] = message

    def finish(self):
        # Rich paints the final phase when the live context closes.
        self.phase = 'All awaited Task attempts are complete.'
        if not self.display:
            self.message(self.phase)

    def message(self, message, *, nl=True):
        if self.display:
            self.console.print(Text(message.rstrip('\n')), end='\n' if nl or message.endswith('\n') else '')
        else:
            click.echo(message, err=True, nl=nl)
