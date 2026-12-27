"""Resolve command selections against their available Task names."""

from fnmatch import fnmatchcase

import click


class TaskMatches:
    """Logs can only reject unmatched selectors after checking individual job names."""

    def __init__(self, names, selectors):
        names = set(names)
        self.unmatched = []
        if not selectors:
            self.selected = names
            return
        self.selected = set()
        for selector in selectors:
            matches = {name for name in names if fnmatchcase(name, selector)}
            if not matches:
                self.unmatched.append(selector)
            self.selected.update(matches)

    def require_all(self):
        if self.unmatched:
            raise click.UsageError("Unmatched Task selectors: " + ", ".join(repr(value) for value in self.unmatched))
        return self.selected


def task_selection(names, selectors):
    """Select whole Tasks, rejecting every unmatched exact name or glob."""
    return TaskMatches(names, selectors).require_all()
