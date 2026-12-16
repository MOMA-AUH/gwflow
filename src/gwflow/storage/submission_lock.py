"""Serialize frontend submission bookkeeping across both working directories."""

import fcntl
import os
from contextlib import ExitStack, contextmanager
from pathlib import Path

from gwflow.display.activity import activity


@contextmanager
def submission_guard(scheduler_dir, working_dir, *, waiting_message="Waiting for frontend submission bookkeeping..."):
    # Distinct paths can lead to the same lock, including via bind mounts.
    # Order the open files on this frontend so reversed pairs cannot deadlock.
    directories = {(Path(path) / ".gwf").resolve() for path in (scheduler_dir, working_dir)}
    with ExitStack() as resources:
        files = {}
        for directory in directories:
            directory.mkdir(parents=True, exist_ok=True)
            lock = resources.enter_context((directory / "gwflow-submission.lock").open("a"))
            info = os.fstat(lock.fileno())
            files[info.st_dev, info.st_ino] = lock
        for identity in sorted(files):
            lock = files[identity]
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                if waiting_message is None:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                else:
                    with activity(waiting_message):
                        fcntl.flock(lock, fcntl.LOCK_EX)
            resources.callback(fcntl.flock, lock, fcntl.LOCK_UN)
        # Hold through gwf's context-exit writes of backend tracking and hashes.
        yield
