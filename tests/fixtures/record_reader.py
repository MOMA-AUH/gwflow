"""Hold a real status reader just before it releases the read marker."""

import errno
import fcntl
import os
from pathlib import Path
import sys
import time

from gwflow.cli import main


ready = Path(sys.argv[1])
release = Path("release")
remove = os.remove


def hold(name, **kwargs):
    if str(name).startswith(".record-access-r-") and not ready.exists():
        ready.write_text(name)
        deadline = time.monotonic() + 20
        while not release.exists():
            if time.monotonic() >= deadline:
                raise TimeoutError("reader release not signalled")
            time.sleep(0.01)
        raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), name)
    return remove(name, **kwargs)


# Simulate each reader on a separate node. Its local advisory locks cannot
# serialize access from either of the other processes.
flock = fcntl.flock


def local_locks(fd, mode):
    number = fd if isinstance(fd, int) else fd.fileno()
    if not os.readlink(f"/proc/self/fd/{number}").endswith(("/records.lock", "/gwflow-submission.lock")):
        flock(fd, mode)


fcntl.flock = local_locks
os.remove = hold
main(args=["status", "--plain"])
