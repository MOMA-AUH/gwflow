"""Cross-host exclusion for one short attempt-record session.

Announce before listing conflicts. Of two conflicting announcements
the later one must see the earlier one if it is still held. If both see
each other, both withdraw and retry with jitter. A fresh name on every
try makes concurrent cleanup of a dead participant safe for successors.
"""

import errno
import os
import random
import re
import stat
import time
from contextlib import contextmanager
from functools import cache
from pathlib import Path
from typing import NamedTuple
from uuid import uuid4

from gwf.exceptions import WorkflowError

_PREFIX = ".record-access-"
_MARKER = re.compile(r"\.record-access-[rw]-[0-9a-f]{32}")
_SUBMISSION = re.compile(r"[a-zA-Z_][a-zA-Z0-9._]*__[0-9a-f]{32}__[0-9a-f]{32}")
_OWNER = re.compile(r"[^/]+/[^/]+/[1-9][0-9]{0,8}" + rf"(?:/[1-9][0-9]*/{_SUBMISSION.pattern})?")
_WAIT = 60


@cache
def _boot():
    # A PID on another host or in a different namespace says nothing
    # about the process that announced itself.
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    return f"{boot}-{os.stat('/proc/self/ns/pid').st_ino}"


def _owner():
    owner = f"{os.uname().nodename}/{_boot()}/{os.getpid()}"
    job = os.environ.get("SLURM_JOB_ID", "")
    submission = os.environ.get("SLURM_JOB_NAME", "")
    if re.fullmatch(r"[1-9][0-9]*", job) and _SUBMISSION.fullmatch(submission):
        owner += f"/{job}/{submission}"
    return owner


def _inactive(owner, *, check_scheduler):
    _, boot, pid, *slurm = owner.split("/")
    if boot == _boot():
        try:
            os.kill(int(pid), 0)
        except ProcessLookupError:
            return True
        return False
    if check_scheduler and slurm:
        from gwf.backends.exceptions import BackendError

        from gwflow.backends.slurm import ManagedSlurmOps
        from gwflow.backends.slurm_observations import SlurmIdentityUnresolved

        job, submission = slurm
        try:
            status = ManagedSlurmOps(os.getcwd()).observe_submission(job, submission=submission)
        except (BackendError, SlurmIdentityUnresolved, OSError):
            return False
        return status.is_final()
    return False


def reserved(name):
    return name.startswith(_PREFIX)


def _retry_busy(operation, name, attempt):
    # Retry only the individual marker operation, never the record session.
    delays = iter((0.002, 0.004, 0.008, 0.016, 0.032))
    while True:
        try:
            return attempt()
        except OSError as error:
            if error.errno != errno.EBUSY:
                raise
            delay = next(delays, None)
            if delay is None:
                raise WorkflowError(f"Cannot {operation} attempt record access marker {name}: {error}. "
                                    "Retry after contention clears.") from error
            time.sleep(delay)


class _Marker(NamedTuple):
    name: str
    owner: str
    inode: int

    def verify(self, directory):
        def check():
            # We already know the expected inode. Check it last so that a
            # same-owner replacement during readlink cannot authorize removal.
            owner = os.readlink(self.name, dir_fd=directory)
            info = _marker_stat(directory, self.name)
            if info.st_ino != self.inode or owner != self.owner:
                raise WorkflowError(f"Attempt record access marker changed: {self.name}")

        _retry_busy("verify", self.name, check)

    def remove(self, directory):
        def remove_verified():
            self.verify(directory)
            os.remove(self.name, dir_fd=directory)

        _retry_busy("remove", self.name, remove_verified)


def _inspect(directory, name):
    """Never follow a marker. Refuse unrelated entries in the reserved namespace."""
    inode = None

    def inspect():
        nonlocal inode
        info = _marker_stat(directory, name)
        # Keep the first observation if reading the symlink target was busy.
        if inode is not None and inode != info.st_ino:
            raise WorkflowError(f"Attempt record access marker changed: {name}")
        inode = info.st_ino
        owner = os.readlink(name, dir_fd=directory)
        if not _OWNER.fullmatch(owner):
            raise WorkflowError(f"Malformed attempt record access owner: {name}")
        return _Marker(name, owner, inode)

    return _retry_busy("inspect", name, inspect)


def _marker_stat(directory, name):
    info = os.stat(name, dir_fd=directory, follow_symlinks=False)
    # A concurrent unlink can finish after lookup but before stat reads
    # the link count. The announcing process will never reuse this name.
    if info.st_nlink == 0:
        raise FileNotFoundError(name)
    if (not _MARKER.fullmatch(name) or not stat.S_ISLNK(info.st_mode)
            or info.st_uid != os.getuid() or info.st_nlink != 1):
        raise WorkflowError(f"Unsafe attempt record access marker: {name}")
    return info


def transient(directory, name):
    """Exclude only coordination entries from the attempt root inventory."""
    if not reserved(name):
        return False
    try:
        _inspect(directory, name)
    except FileNotFoundError:
        pass  # A conflicting participant withdrew during the inventory.
    return True


def _conflict(directory, mine, write):
    names = os.listdir(directory)
    if mine not in names:
        raise WorkflowError("Attempt record access marker disappeared")
    for name in names:
        if name == mine or not reserved(name):
            continue
        try:
            peer = _inspect(directory, name)
        except FileNotFoundError:
            continue
        if write or name.startswith(_PREFIX + "w-"):
            return peer
    return None


@contextmanager
def guard(directory, root, *, write):
    owner = _owner()
    deadline = time.monotonic() + _WAIT
    check_after = time.monotonic() + 1
    delay = 0.002
    while True:
        name = _PREFIX + ("w-" if write else "r-") + uuid4().hex
        # A symlink publishes the entire owner atomically. Its target is
        # diagnostic data, never resolved as a path.
        # Repeat exclusive creation at the same name. An ambiguous success
        # must fail closed on EEXIST, even if the target matches this process.
        try:
            _retry_busy("create", name, lambda: os.symlink(owner, name, dir_fd=directory))
        except FileExistsError as error:
            raise WorkflowError(f"Attempt record access marker already exists: {root / name}. "
                                "Confirm owner inactivity before recovery.") from error
        marker = _inspect(directory, name)
        if marker.owner != owner:
            raise WorkflowError(f"Attempt record access marker changed: {root / name}")
        try:
            peer = _conflict(directory, name, write)
            if peer is None:
                yield marker
                return
        finally:
            try:
                marker.remove(directory)
            except FileNotFoundError as error:
                raise WorkflowError(f"Attempt record access marker disappeared: {root / name}. "
                                    "Check for concurrent changes before retrying.") from error

        # Withdraw before waiting or checking a remote job. Time alone
        # cannot establish inactivity, even for an apparently stuck writer.
        now = time.monotonic()
        check_scheduler = now >= min(check_after, deadline)
        if check_scheduler:
            check_after = now + 5
        if _inactive(peer.owner, check_scheduler=check_scheduler):
            try:
                peer.remove(directory)
            except FileNotFoundError:
                pass
            continue
        if now >= deadline:
            try:
                peer.verify(directory)
            except FileNotFoundError:
                continue
            raise WorkflowError(f"Attempt record access still held by {peer.owner} ({root / peer.name}). "
                                "Confirm owner inactivity before recovery.")
        time.sleep(random.uniform(delay / 2, delay))
        delay = min(delay * 2, 0.1)
