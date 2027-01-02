"""Shared status widgets and navigation for captured snapshots."""

import time
from dataclasses import dataclass

from rich.cells import cell_len
from rich.text import Text
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Vertical, VerticalScroll
from textual.screen import Screen
from textual.widgets import Collapsible, OptionList, SelectionList, Static
from textual.widgets._collapsible import CollapsibleTitle

from gwflow.display.progress import progress_display, target_display
from gwflow.display.states import STATE_STYLES


def state_text(state):
    symbol, style = STATE_STYLES[state]
    return Text(f"{symbol} {state}", style=style)


def middle_name(value, width):
    if cell_len(value) <= width:
        return value
    if width < 2:
        return "…"[:width]
    left = Text(value)
    left.truncate((width - 1) // 2, overflow="crop")
    available, suffix = width - left.cell_len - 1, []
    for char in reversed(value):
        if cell_len(char) > available:
            break
        suffix.append(char)
        available -= cell_len(char)
    return left.plain + "…" + "".join(reversed(suffix))


class Breadcrumb:
    def __init__(self, parts):
        self.parts = parts

    def __rich_console__(self, console, options):
        yield Text(middle_name(" > ".join(self.parts), options.max_width), no_wrap=True)


class Shortcuts:
    """Fit complete key–action pairs on one line, in priority order."""

    def __init__(self, *actions, back=None, show_help=True, show_quit=True):
        self.actions = actions
        self.trailing = ([('Esc', back)] if back else []) + ([('?', 'Help')] if show_help else [])
        if show_quit:
            self.trailing.append(('q', 'Quit'))

    def __rich_console__(self, console, options):
        def width(items):
            return sum(cell_len(key + ' ' + label) for key, label in items) + max(0, len(items) - 1) * 3

        selected = []
        for action in self.actions:
            if width([*selected, action, *self.trailing]) <= options.max_width:
                selected.append(action)
        result = Text(no_wrap=True, overflow='crop')
        for key, label in [*selected, *self.trailing]:
            if result:
                result.append(' │ ', style='dim')
            result.append(key, style='bold cyan')
            result.append(' ' + label)
        yield result


class Scope:
    def __init__(self, shown, selected, total, selectors, states, name_query):
        self.shown, self.selected, self.total = shown, selected, total
        self.selectors, self.states = selectors, states
        self.name_query = name_query or "none"

    def __rich_console__(self, console, options):
        width = options.max_width
        if width < 60:
            states = middle_name(self.states, max(4, (width - 16) // 2))
            name_query = middle_name(self.name_query, width - cell_len(states) - 16)
            counts = f"{self.shown}/{self.selected} selected; workflow {self.total}"
            if len("Showing ") + len(counts) <= width:
                counts = "Showing " + counts
            yield Text.assemble(
                counts + "\n",
                ("Scope:", "bold"), f" {middle_name(self.selectors, width - 7)}\n",
                ("State:", "bold"), f" {states}; ", ("Name:", "bold"), f" {name_query}",
            )
        else:
            states = middle_name(self.states, max(8, width // 4))
            selectors = middle_name(self.selectors, (width - 24) // 3)
            name_query = middle_name(self.name_query, width - cell_len(states) - cell_len(selectors) - 24)
            yield Text.assemble(
                f"Showing {self.shown} of {self.selected} selected Tasks ({self.total} in workflow)\n",
                ("Scope:", "bold"), f" {selectors}; ",
                ("State:", "bold"), f" {states}; ", ("Name:", "bold"), f" {name_query}",
            )


class ProgressColumns:
    """Shared headings and widths for a list of names, progress, and states."""

    def __init__(self, name_width, fraction_width, *, progress_label="Reusable", state_width=None, name_label="Name",
                 detail_width=0, minimum_name_width=12):
        self.name_width, self.fraction_width = max(8, name_width), fraction_width
        self.minimum_name_width = minimum_name_width
        self.progress_label, self.state_width = progress_label, state_width
        self.state_label = "Other states" if state_width is None else "State"
        self.name_label = name_label
        self.detail_width = max(len("Details"), detail_width) if detail_width else 0

    def name_budget(self, width):
        return min(self.name_width, max(self.minimum_name_width, width // 4))

    def bar_width(self, width):
        if self.detail_width and self.state_width is not None and width >= 70:
            name = self.name_budget(width)
            available = width - name - self.state_width - self.fraction_width - 9 - min(self.detail_width, 20)
            minimum = max(6, len(self.progress_label) - self.fraction_width - 3)
            return max(minimum, min(14, available))
        return 14

    def inline_detail_width(self, width):
        if not self.detail_width or self.state_width is None or width < 70:
            return 0
        name = self.name_budget(width)
        available = width - (self.bar_width(width) + 3 + self.fraction_width) - self.state_width - name - 6
        return min(self.detail_width, available) if available >= len("Details") else 0

    def widths(self, width):
        detail = self.inline_detail_width(width)
        progress = self.bar_width(width) + 3 + self.fraction_width
        if detail:
            return min(self.name_width, width - progress - self.state_width - detail - 6), progress
        available = width * 2 // 5 if self.state_width is None else width - progress - self.state_width - 4
        return min(self.name_width, max(8, available)), progress

    def progress(self, completed, total, *, bar_width=14):
        text = target_display(completed, total, bar_width, fraction_width=self.fraction_width)
        if not total:
            text.pad_right(self.fraction_width + bar_width + 2)
        return text

    def __rich_console__(self, console, options):
        if options.max_width < 70:
            yield Text(f"{self.name_label} / {self.progress_label} / {self.state_label}", style="bold")
        else:
            name, progress = self.widths(options.max_width)
            tail = f"{self.state_label:<{self.state_width}}  Details" if self.inline_detail_width(options.max_width) else self.state_label
            yield Text(f"{self.name_label:<{name}}  {self.progress_label:<{progress}}  {tail}", style="bold")


class JobColumns:
    def __init__(self, jobs):
        self.name_width = max((cell_len(job['local']) for job in jobs), default=8)
        self.state_width = max((job_state_text(job).cell_len for job in jobs), default=5)

    def width(self, width):
        return max(8, min(self.name_width, width - self.state_width - 2))

    def __rich_console__(self, console, options):
        yield Text(f"{'Name':<{self.width(options.max_width)}}  State", style="bold")


def job_state_text(job):
    state = state_text(job["observed_state"])
    if job["requires_repetition"]:
        state.append("; repeat required")
    return state


class GroupPrompt:
    def __init__(self, label, counts, total, matching, columns, targets=None):
        self.label, self.counts, self.total, self.matching = label, counts, total, matching
        self.columns = columns
        self.targets = targets

    def __rich_console__(self, console, options):
        states = Text()
        for state, count in self.counts.items():
            if state == "reusable":
                continue
            if states:
                states.append("  ")
            states.append_text(state_text(state))
            states.append(f" {count}")
        if self.targets:
            if states:
                states.append("  ")
            states.append("Targets completed ", style="bold")
            states.append_text(target_display(self.targets.completed, self.targets.total, width=8))
        name_width, progress_width = self.columns.widths(options.max_width)
        single_line = options.max_width >= 70 and name_width + progress_width + states.cell_len + 4 <= options.max_width
        if single_line:
            name = middle_name(self.label, name_width)
            line = Text(name + " " * (name_width - cell_len(name)) + "  ")
            line.append_text(self.columns.progress(self.counts['reusable'], self.total))
            line.append("  ")
        else:
            line = Text(middle_name(self.label, options.max_width) + "\n")
            width = max(3, min(18, options.max_width - len(f"{self.counts['reusable']}/{self.total}") - 5))
            progress = Text.assemble(("✓ ", "green"))
            progress.append_text(progress_display(self.counts['reusable'], self.total, width))
            line.append_text(progress)
            if states:
                line.append("\n" if progress.cell_len + states.cell_len + 2 > options.max_width else "  ")
        line.append_text(states)
        if self.matching is not None:
            line.append(f"\n{self.matching} Task{'s match' if self.matching != 1 else ' matches'} the filter")
        yield line


def task_summary(detail):
    parts = []
    for part in detail.split('; '):
        words = part.split()
        if len(words) == 3 and words[0].isdigit() and words[1] in ('job', 'jobs'):
            part = f'{words[0]} {words[2]}'
        parts.append(part)
    return ' · '.join(parts)


@dataclass(frozen=True)
class TreePrefix:
    depth: int = 0
    marker: str = ""

    @property
    def width(self):
        return 2 * self.depth + len(self.marker)

    @property
    def compact_width(self):
        return min(2 * self.depth, len(f"…{self.depth} ")) + len(self.marker)

    @property
    def minimum_name_width(self):
        return self.compact_width + 12

    def fit(self, name, width):
        if self.width + cell_len(name) <= width:
            return "  " * self.depth + self.marker + name
        # Reserve room for the disclosure marker and both ends of a long name.
        # When indentation no longer fits, show the depth in its place.
        available = width - len(self.marker)
        if not self.depth:
            return self.marker + middle_name(name, max(0, available))
        budget = min(width // 3, available - min(12, cell_len(name)))
        if self.depth * 2 <= max(2, budget):
            indent = "  " * self.depth
        else:
            indent = f"…{self.depth} "
        return indent + self.marker + middle_name(name, max(0, available - len(indent)))


class ContextPrompt:
    def __init__(self, label, prefix, problems):
        self.label, self.prefix, self.problems = label, prefix, problems

    def __rich_console__(self, console, options):
        suffix = " (context)"
        name = self.prefix.fit(self.label, options.max_width - len(suffix))
        line = Text(name + suffix, style="dim")
        if self.problems:
            line.append("\n  " + self.problems)
        yield line


class _ProgressPrompt:
    style = ""

    def __init__(self, display_name, completed, total, state, columns, *, detail="", prefix=TreePrefix()):
        self.display_name = display_name
        self.completed, self.total = completed, total
        self.state, self.columns = state, columns
        self.detail = task_summary(detail)
        self.prefix = prefix

    def __rich_console__(self, console, options):
        state = self.state
        completed, total = self.completed, self.total
        fraction = f"{completed}/{total}"
        name_width, progress_width = self.columns.widths(options.max_width)
        detail_indent = 2
        inline_detail = False
        if (options.max_width >= 70 and name_width > self.prefix.compact_width
                and name_width + progress_width + state.cell_len + 4 <= options.max_width):
            name = self.prefix.fit(self.display_name, name_width)
            line = Text(name + " " * (name_width - cell_len(name)) + "  ", style=self.style)
            detail_width = self.columns.inline_detail_width(options.max_width)
            line.append_text(self.columns.progress(completed, total,
                                                  bar_width=self.columns.bar_width(options.max_width)))
            line.append("  ")
            line.append_text(state)
            inline_detail = detail_width and cell_len(self.detail) <= detail_width and '\n' not in self.detail
            if inline_detail and self.detail:
                line.append(' ' * (self.columns.state_width - state.cell_len + 2))
                line.append(self.detail)
            detail_indent = name_width + 2
        else:
            width = max(3, min(18, options.max_width - state.cell_len - len(fraction) - 5))
            line = Text(self.prefix.fit(self.display_name, options.max_width) + "\n", style=self.style)
            line.append_text(state)
            line.append("  ")
            line.append_text(target_display(completed, total, width))
        if self.detail and not inline_detail:
            for detail_line in Text(self.detail).wrap(console, max(1, options.max_width - detail_indent)):
                line.append("\n" + " " * detail_indent + detail_line.plain)
        yield line


class TaskPrompt(_ProgressPrompt):
    def __init__(self, task, columns, display_name, *, prefix=TreePrefix()):
        super().__init__(display_name, task["completed"], task["total"], state_text(task["state"]), columns,
                         detail=task["detail"], prefix=prefix)


class TreeGroupPrompt(_ProgressPrompt):
    style = "bold cyan"

    def __init__(self, group, columns, prefix, *, detail=""):
        super().__init__(group.label, group.targets.completed, group.targets.total, Text(group.reuse), columns,
                         prefix=prefix, detail=detail)


class JobPrompt:
    def __init__(self, job, columns, display_name=None, *, prefix=TreePrefix()):
        self.job, self.columns = job, columns
        self.display_name = display_name or job["local"]
        self.prefix = prefix

    def __rich_console__(self, console, options):
        state = job_state_text(self.job)
        name_style = "italic grey70" if self.job["local"] in ("gwflow_prepare", "gwflow_complete") else ""
        if isinstance(self.columns, ProgressColumns):
            # Expanded jobs share their parent Task's state column.
            name_width, progress_width = self.columns.widths(options.max_width)
            gap = progress_width + 4
        else:
            name_width = self.columns.width(options.max_width)
            gap = 2
        stack = self.prefix.depth and name_width < self.prefix.minimum_name_width
        if not stack and name_width + gap + state.cell_len <= options.max_width:
            name = self.prefix.fit(self.display_name, name_width)
            yield Text.assemble((name, name_style), " " * (name_width - cell_len(name) + gap), state)
        else:
            yield Text.assemble((self.prefix.fit(self.display_name, options.max_width), name_style), "\n", state)


def failure_summary(failure):
    return (failure.partition("Error: ")[2] or failure).partition("Traceback:")[0].strip()


class VimScroll(VerticalScroll):
    """Scrollable pane that also scrolls one line with the vim keys j and k."""

    BINDINGS = [Binding("j", "scroll_down", show=False), Binding("k", "scroll_up", show=False)]


class NavigableList(OptionList):
    """Row listing whose highlight also moves with the vim keys j and k."""

    BINDINGS = [Binding("j", "cursor_down", show=False), Binding("k", "cursor_up", show=False)]

    @property
    def highlighted_line(self):
        # Textual 8 indexes the first rendered line of each option internally.
        # Fall back to the row index if that optional layout hint goes away.
        return getattr(self, "_index_to_line", {}).get(self.highlighted, self.highlighted)


class FilterList(SelectionList):
    """State choices whose highlight also moves with the vim keys j and k."""

    BINDINGS = [Binding("j", "cursor_down", show=False), Binding("k", "cursor_up", show=False)]


class InspectionStatus(Static):
    """Snapshot age and acquisition outcome, independent of the current view."""

    def update_status(self):
        browser = self.app
        lines = []
        if browser.snapshot is not None:
            age = max(0, int(time.time() - browser.snapshot["finished"]))
            prefix = "Showing previous snapshot;" if browser.failure else "Last inspection finished"
            lines.append(f"{prefix} {age}s ago")
        if browser.inspection is not None:
            elapsed = int(time.monotonic() - browser.inspection.started)
            lines.append(f"Refreshing... {elapsed}s elapsed")
            lines.append(browser.inspection.progress(max(40, self.size.width)))
        if browser.failure:
            summary = " ".join(failure_summary(browser.failure).split())
            lines.append(middle_name("Refresh failed: " + summary, max(40, self.size.width)))
            lines.append("Press Enter for error details" if self.has_focus else "Tab then Enter: error details")
        if browser.navigation_notice:
            lines.append(middle_name(browser.navigation_notice, max(40, self.size.width)))
        self.can_focus = bool(browser.failure)
        value = Text("\n").join(line if isinstance(line, Text) else Text(line) for line in lines)
        if value != getattr(self, "last_value", None):
            self.update(value)
            self.last_value = value

    def on_mount(self):
        self.update_status()

    def on_resize(self):
        self.update_status()

    def on_focus(self):
        # Textual updates has_focus in its base event handler, after this one.
        self.call_later(self.update_status)

    def on_blur(self):
        self.call_later(self.update_status)

    def on_key(self, event):
        browser = self.app
        if event.key == "enter" and browser.failure:
            browser.open_menu(ErrorView(browser.failure, browser.captured_output, previous=True))
            event.stop()


class BrowserView(Screen):
    AUTO_FOCUS = ""
    pinned = False
    BINDINGS = [Binding("escape", "app.back", show=False)]

    def __init__(self, breadcrumb):
        super().__init__()
        self.breadcrumb = breadcrumb
        self.section_states = {}
        self.available = True

    @property
    def snapshot(self) -> dict:
        snapshot = self.app.snapshot
        assert snapshot is not None
        return snapshot

    def heading(self):
        return Vertical(Static(Breadcrumb(self.breadcrumb), classes="breadcrumb"), InspectionStatus(), classes="view-heading")

    def scope(self):
        browser = self.app
        shown = sum(browser.matches(task) for task in self.snapshot["tasks"])
        selectors = ", ".join(browser.selectors) or "all Tasks"
        states = ", ".join(browser.statuses) or "all"
        return Static(Scope(shown, len(self.snapshot["tasks"]), self.snapshot["total"], selectors, states,
                            browser.name_query))

    def footer(self):
        return self.shortcut_bar(('Enter', 'Open'), ('↑↓/jk', 'Select'), ('/', 'Search'),
                                 ('f', 'Filter'), ('r', 'Refresh'))

    def shortcut_bar(self, *actions, back='Back', show_help=True, show_quit=True):
        return Static(Shortcuts(*actions, back=back if len(self.app.screen_stack) > 2 else None,
                                show_help=show_help, show_quit=show_quit), classes='shortcuts')

    def listing(self, options, columns, title, *, classes="", list_id=None):
        panel = Vertical(Vertical(Static(columns, classes="list-columns"), classes="list-heading"),
                         NavigableList(*options, classes="listing table-list", id=list_id),
                         classes="listing-panel " + classes)
        panel.border_title = title
        return panel

    def notices(self, *, can_focus=True):
        if self.snapshot.get("notices"):
            with VimScroll(classes="notice-pane", can_focus=can_focus):
                yield Static(Text(self.snapshot["notices"], style="yellow"))

    def observe_snapshot(self):
        return True

    def selection(self) -> tuple[dict | None, dict | None]:
        return None, None

    def on_mount(self):
        if self.focused is None and self.focus_chain:
            self.set_focus(self.focus_chain[0])

    def on_resize(self, event):
        self.set_class(event.size.height < 18, "compact")
        # Stacking can make the selected row taller than its previous viewport.
        for listing in self.query(OptionList):
            self.call_after_refresh(listing.scroll_to_highlight)

    def section(self, title):
        return Collapsible(title=title, collapsed=self.section_states.get(title, True))

    def capture_navigation(self):
        focused = self.focused
        return dict(rows=[(listing.highlighted_option.id if listing.highlighted_option else None,
                           listing.highlighted, listing.scroll_offset) for listing in self.query(OptionList)],
                    scrolls=[pane.scroll_offset for pane in self.query(VerticalScroll)],
                    collapsed={section.title: section.collapsed for section in self.query(Collapsible)},
                    focus=(type(focused), focused.id, list(self.query(type(focused))).index(focused))
                    if focused is not None else None)

    def restore_navigation(self, saved):
        for listing, (identifier, index, offset) in zip(self.query(OptionList), saved['rows']):
            indices = {option.id: position for position, option in enumerate(listing.options)}
            selected = indices.get(identifier, min(index or 0, listing.option_count - 1))
            listing.highlighted = selected if listing.option_count else None
            if selected == index:
                listing.scroll_to(offset.x, offset.y, animate=False, immediate=True)
            else:
                listing.scroll_to_highlight()
        if saved['focus'] is not None:
            kind, identifier, index = saved['focus']
            controls = list(self.query(kind))
            focused = next((control for control in controls if identifier and control.id == identifier),
                           controls[index] if index < len(controls) else None)
            if focused is not None:
                self.set_focus(focused, scroll_visible=False)
        for pane, offset in zip(self.query(VerticalScroll), saved['scrolls']):
            pane.scroll_to(offset.x, offset.y, animate=False, immediate=True)

    async def refresh_contents(self, navigation=None):
        navigation = self.capture_navigation() if navigation is None else navigation
        self.section_states = navigation['collapsed']
        # Do not send keys to removed widgets while restoring the saved focus.
        self.set_focus(None, scroll_visible=False)
        await self.recompose()
        self.app.call_after_refresh(self.restore_navigation, navigation)


class ErrorView(BrowserView):
    def __init__(self, failure, output, *, previous=False):
        super().__init__(["Refresh failed" if previous else "No snapshot available"])
        self.failure, self.output = failure, output
        self.previous = previous

    def heading(self):
        return super().heading() if self.previous else Static(Breadcrumb(self.breadcrumb), classes="breadcrumb")

    def compose(self) -> ComposeResult:
        yield self.heading()
        with VimScroll():
            yield Static(failure_summary(self.failure), markup=False)
            with self.section("Error details"):
                yield Static(Text.from_ansi(self.failure))
            if self.output:
                with self.section("Captured workflow output"):
                    yield Static(Text.from_ansi(self.output))
        yield self.shortcut_bar(('r', 'Retry'), ('Enter', 'Toggle details'), ('Tab', 'Controls'),
                                show_help=self.app.snapshot is not None)

    def on_mount(self):
        self.set_focus(self.query_one(CollapsibleTitle))
