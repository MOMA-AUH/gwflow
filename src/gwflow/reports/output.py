"""Render report lines, preserving identifiers across terminal widths."""

import os
import sys
import textwrap

import click
from rich.console import Console
from rich.panel import Panel
from rich.text import Text

from gwflow.display.terminal import supports_decoration, supports_unicode
from gwflow.reports.command_hints import CommandHints


class ReportOutput:
    """Print a static snapshot; terminal controls never change observations."""

    def __init__(self, store, *, plain=False, hints=CommandHints(), stream=None):
        self.hints = hints
        self.store = store
        self.stream = stream = sys.stdout if stream is None else stream
        self.terminal = stream.isatty()
        self.unicode = supports_unicode(stream)
        self.plain = plain or not supports_decoration(stream)
        no_color = bool(os.environ.get("NO_COLOR"))
        self.console = Console(file=stream, force_terminal=self.terminal and not self.plain,
                               color_system=None if self.plain or no_color else "auto",
                               no_color=self.plain or no_color, markup=False, highlight=False)

    def text(self, value, *, style=""):
        return Text(value, style=style, no_wrap=False, overflow="fold")

    def line(self, value, *, style=""):
        if not self.terminal:
            click.echo(value, color=False, file=self.stream)
        else:
            if not self.unicode:
                value = value.encode(self.console.encoding, errors="backslashreplace").decode(self.console.encoding)
            self.console.print(self.text(value, style=style if not self.plain else ""))

    def notice(self, message):
        if self.plain:
            self.line(message)
        else:
            self.console.print(Panel(self.text(message), border_style="yellow", title="Notice"))

    def status_line(self, value, *, style=""):
        """Wrap prose at whitespace; leave identifiers intact for the terminal."""
        if isinstance(value, Text):
            if not self.plain:
                self.console.print(value, style=style)
                return
            value = value.plain
        if not self.terminal:
            click.echo(value, color=False, file=self.stream)
            return
        for paragraph in value.split("\n"):
            indent = paragraph[:len(paragraph) - len(paragraph.lstrip())]
            lines = textwrap.wrap(paragraph, width=self.console.width, subsequent_indent=indent,
                                  break_long_words=False, break_on_hyphens=False) or [""]
            rendered = "\n".join(lines)
            if not self.unicode:
                rendered = rendered.encode(self.console.encoding, errors="backslashreplace").decode(self.console.encoding)
            self.console.print(Text(rendered, style=style if not self.plain else ""), soft_wrap=True)
