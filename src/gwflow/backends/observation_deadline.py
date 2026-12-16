"""Bound scheduler observation without interrupting writes."""

import signal
from contextlib import contextmanager

import click


class _ObservationTimeout(click.ClickException):
    """Escape backend retries that catch OSError (including TimeoutError)."""


@contextmanager
def observation_deadline():
    # gwf's local client retries a missing worker for hours. Frontends that
    # can use disk evidence need bounded observation without timing out writes.
    def expired(signum, frame):
        raise _ObservationTimeout("scheduler observation timed out")

    previous = signal.signal(signal.SIGALRM, expired)
    timer = signal.setitimer(signal.ITIMER_REAL, 5)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, *timer)
        signal.signal(signal.SIGALRM, previous)
