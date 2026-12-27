"""Serialize frontend submission bookkeeping across both working directories."""

import fcntl
import os
from contextlib import ExitStack, contextmanager
from pathlib import Path

from gwf.exceptions import WorkflowError

from gwflow.display.activity import activity


@contextmanager
def submission_guard(scheduler_dir, working_dir, *, waiting_message="Waiting for frontend submission bookkeeping..."):
    # Distinct paths can lead to the same lock, including via bind mounts.
    # Order the open files on this frontend so reversed pairs cannot deadlock.
    directories = {(Path(path) / ".gwf").resolve() for path in (scheduler_dir, working_dir)}
    with ExitStack() as resources:
        files = {}
        identities = {}
        for directory in directories:
            directory.mkdir(parents=True, exist_ok=True)
            path = directory / "gwflow-submission.lock"
            lock = resources.enter_context(path.open("a"))
            info = os.fstat(lock.fileno())
            files[info.st_dev, info.st_ino] = lock
            identities[path] = directory.stat(), info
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

        def verify():
            """A guarded inventory depends on every frontend still seeing these locks."""
            for path, (parent, held) in identities.items():
                try:
                    current = path.stat(follow_symlinks=False)
                    if (os.path.samestat(parent, path.parent.stat(follow_symlinks=False))
                            and os.path.samestat(held, current) and held.st_ctime_ns == current.st_ctime_ns):
                        continue
                except OSError as error:
                    raise WorkflowError(f"Cannot verify submission guard: {path}") from error
                raise WorkflowError(f"Submission guard changed: {path}")

        # Hold through gwf's context-exit writes of backend tracking and hashes.
        yield verify
