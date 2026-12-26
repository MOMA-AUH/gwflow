"""Transient facts belonging to one planning pass, never mutation authority."""

from collections import OrderedDict
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from copy import deepcopy
from typing import NamedTuple


class _Pass(NamedTuple):
    facts: dict
    resources: ExitStack
    decoded_json: OrderedDict | None


_current: ContextVar[_Pass | None] = ContextVar("gwflow_planning_observations", default=None)


def active():
    return _current.get() is not None


@contextmanager
def observation():
    """Bound a standalone inspection without discarding an enclosing pass."""
    if active():
        yield
    else:
        with planning_pass():
            yield


@contextmanager
def planning_pass(*, decoded_json=None):
    facts = {}
    with ExitStack() as resources:
        token = _current.set(_Pass(facts, resources, decoded_json))
        try:
            yield
        finally:
            facts.clear()
            _current.reset(token)


def resource(kind, open_resource):
    """Retain a private read resource, closing it at every scope exit."""
    scope = _current.get()
    if scope is None:
        return None
    key = "resource", kind
    if key not in scope.facts:
        scope.facts[key] = scope.resources.enter_context(open_resource())
    return scope.facts[key]


def reuse(kind, key, observe, *, refresh=False, select=None):
    scope = _current.get()
    if scope is None:
        value = observe()
        return value if select is None else deepcopy(select(value))
    # Only managed JSON with a fresh path and file signature can cross
    # passes. Never share absent reads, handles or derived observations.
    if scope.decoded_json is not None and kind == "json" and key is not None:
        facts = scope.decoded_json
        if key in facts:
            facts.move_to_end(key)
        elif len(facts) >= 256:
            facts.popitem(last=False)
    else:
        facts = scope.facts
        key = kind, key
    if refresh:
        facts.pop(key, None)
    if key not in facts:
        facts[key] = observe()
    # Callers own their observations, including nested admission records.
    # A private selector can extract a small value without copying a complete
    # history. It must not modify the stored observation; callers still own
    # the returned value, never the cached authority.
    value = facts[key] if select is None else select(facts[key])
    return deepcopy(value)
