"""Attempt-scoped authority and coordination for logical lifecycle records.

The persistent lock is never replaced. A state document selects loose records
or embeds the authoritative collection. Sessions are short: callers must leave
before inspecting another attempt, running commands, copying data or waiting
for a scheduler. Metadata child handles live only for the duration of a locked session.
"""

import fcntl
import json
import os
import re
import stat
from collections import OrderedDict
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from copy import deepcopy
from functools import wraps

from gwf.exceptions import WorkflowError

from gwflow.attempts import record_guard
from gwflow.attempts.compaction import compact
from gwflow.attempts.identifiers import valid_identifier
from gwflow.attempts.record_access import RecordAccess
from gwflow.attempts.record_publication import publish_state
from gwflow.attempts.restoration import restore
from gwflow.authoring.names import valid_task_name
from gwflow.inspection import observation_cache
from gwflow.storage import owned_files
from gwflow.storage.relative_paths import relative_path

_STATE = "record-state.json"
_LOCK = "records.lock"
_PHASES = {"individual", "consolidating", "compacted", "restoring"}
_OPERATION_RECORDS = {"staging.json", "transfer.json", "manifest.json", "installed.json", "output-cleanup.json",
                      "completion.json", "repair.json", "installation.json", "compaction.json"}
_current = ContextVar("gwflow_attempt_records", default=None)


def _logical_name(name):
    if (not isinstance(name, str) or relative_path(name) != name
            or name.split("/")[0] in {_STATE, _LOCK} or record_guard.reserved(name)
            or any(part.startswith(".pending-") for part in name.split("/"))):
        raise WorkflowError(f"Invalid logical attempt record name: {name!r}")
    return name


class _Documents:
    """Optional reuse between bounded attempt observations, without handles.

    Each access session pins its decoded document until it ends. This LRU also
    avoids parsing on nearby fresh observations. A later revisit after eviction
    starts a new observation, rather than retaining every workflow's history.
    """

    def __init__(self):
        self.values = OrderedDict()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.values.clear()

    def read(self, path, signature, load):
        previous = self.values.pop(path, None)
        value = previous[1] if previous is not None and previous[0] == signature else load()
        self.values[path] = (signature, value)
        if len(self.values) > 8:
            self.values.popitem(last=False)
        return value


class AttemptRecords:
    def __init__(self, task_directory, attempt):
        self._identity = {key: attempt[key] for key in ("owner", "task", "attempt")}
        if (not valid_identifier(self._identity["owner"]) or not valid_identifier(self._identity["attempt"])
                or not valid_task_name(self._identity["task"])):
            raise WorkflowError("Invalid attempt record identity")
        self._root = task_directory / "attempts" / attempt["attempt"]
        self._operation = attempt.get("operation")

    def _name(self, name):
        if name in _OPERATION_RECORDS:
            if not valid_identifier(self._operation):
                raise WorkflowError("Missing attempt operation identity")
            name = f"operations/{self._operation}/{name}"
        return _logical_name(name)

    def initialize(self):
        """Allocate a new namespace; never adopt a missing state or lock."""
        with owned_files.directory(self._root.parent, create=True) as parent:
            os.mkdir(self._root.name, dir_fd=parent)
            owned_files.sync_directory(parent)
        with owned_files.directory(self._root) as directory:
            fd = os.open(_LOCK, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                         0o600, dir_fd=directory)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                os.fsync(fd)
                document = {
                    "kind": "gwflow.record-state", "schema": 1, **self._identity,
                    "revision": 0, "phase": "individual", "records": None,
                    "directory": {"inode": os.fstat(directory).st_ino},
                    "lock": {"inode": os.fstat(fd).st_ino},
                }
                state = RecordAccess(document, directory, os.fstat(fd))
                owned_files.publish(self._root / _STATE, document, replace=False,
                               parent_directory=state.parent(_STATE))
                self._verify_access(state)
            finally:
                os.close(fd)

    def _load(self, directory, lock):
        info = os.stat(_STATE, dir_fd=directory, follow_symlinks=False)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise WorkflowError("Attempt record-state must be a regular, unlinked file")

        def decode():
            with owned_files._regular_at(directory, self._root / _STATE) as fd:
                if owned_files._signature(os.fstat(fd)) != owned_files._signature(info):
                    raise WorkflowError("Attempt record-state changed while opening")
                with os.fdopen(fd, closefd=False) as stream:
                    state = json.load(stream)
            if (not isinstance(state, dict) or state.get("kind") != "gwflow.record-state"
                    or type(state.get("schema")) is not int or state["schema"] != 1
                    or type(state.get("revision")) is not int or state["revision"] < 0
                    or not isinstance(state.get("phase"), str) or state["phase"] not in _PHASES):
                raise WorkflowError("Malformed or unsupported attempt record-state")
            records = state.get("records")
            if state["phase"] == "individual":
                if "records" not in state or records is not None:
                    raise WorkflowError("Individual record-state must select loose records")
            else:
                if not isinstance(records, dict):
                    raise WorkflowError("Missing authoritative attempt record collection")
                for name, record in records.items():
                    _logical_name(name)
                    if not isinstance(record, dict):
                        raise WorkflowError(f"Malformed authoritative attempt record: {name}")
                    parts = name.split("/")
                    if any("/".join(parts[:index]) in records for index in range(1, len(parts))):
                        raise WorkflowError("Conflicting authoritative attempt record names")
            return state

        cache = observation_cache.resource("attempt-documents", _Documents)
        state = decode() if cache is None else cache.read(self._root, owned_files._signature(info), decode)
        if (any(state.get(key) != value for key, value in self._identity.items())
                or state.get("directory") != {"inode": os.fstat(directory).st_ino}
                or state.get("lock") != {"inode": os.fstat(lock).st_ino}):
            raise WorkflowError("Attempt record-state ownership or lock identity changed")
        return state

    @contextmanager
    def access(self, *, write=False, verify_attempt_files=False):
        """One coherent logical observation or short exclusive mutation."""
        active = _current.get()
        if active is not None:
            records, writable, state = active
            if records._root != self._root or records._identity != self._identity:
                raise WorkflowError("Cannot nest record locks across attempts")
            if write and not writable:
                raise WorkflowError("Cannot mutate a shared record observation")
            yield state
            return
        try:
            # Revalidate the borrowed directory once, before releasing the
            # attempt lock and marker, even if inspection evicted its handle.
            with ExitStack() as handles, owned_files._read_directory(self._root, recheck=True, write=write) as borrowed:
                # Metadata inspection may evict the borrowed cache entry while
                # this session still needs its original directory identity.
                directory = os.dup(borrowed)
                handles.callback(os.close, directory)
                fd = os.open(_LOCK, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
                             dir_fd=directory)
                handles.callback(os.close, fd)
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise WorkflowError("Attempt record lock must be a regular, unlinked file")
                fcntl.flock(fd, fcntl.LOCK_EX if write else fcntl.LOCK_SH)
                marker = handles.enter_context(record_guard.guard(directory, self._root, write=write))
                current = os.stat(_LOCK, dir_fd=directory, follow_symlinks=False)
                if owned_files._signature(current) != owned_files._signature(info):
                    raise WorkflowError("Attempt record lock changed while acquiring access")
                if verify_attempt_files:
                    handles.enter_context(owned_files.unchanged_files(directory, _STATE))
                state = RecordAccess(self._load(directory, fd), directory, info, marker=marker)
                if verify_attempt_files and state.document["phase"] == "individual":
                    handles.enter_context(owned_files.unchanged_files(directory, "attempt.json", "ready.json"))
                token = _current.set((self, write, state))
                try:
                    yield state
                    self._verify_lock(state)
                finally:
                    _current.reset(token)
                    state.close()
        except FileExistsError:
            raise
        except (OSError, ValueError, UnicodeError) as error:
            raise WorkflowError(f"Cannot access authoritative attempt records {self._root}: {error}") from error

    def read(self, name):
        name = self._name(name)
        with self.access() as state:
            if state.document["phase"] != "individual":
                return deepcopy(state.document["records"].get(name))
            # Loose metadata directories can disappear during a later storage
            # transition. Never retain their descriptors in a planning cache.
            return owned_files.read_json(self._root / name, parent_directory=state.parent(name))

    def publish(self, name, record, *, replace=True):
        name = self._name(name)
        with self.access(write=True) as state:
            self._verify_access(state)
            document = state.document
            updated = {**document, "revision": document["revision"] + 1}
            if document["phase"] == "individual":
                # Invalidate derived observations before changing loose evidence.
                # A crash can leave an unused revision, never a changed record
                # still covered by a previously observed revision.
                owned_files.publish(self._root / _STATE, updated, parent_directory=state.parent(_STATE))
                state.document = updated
                # The revision is durable. A displaced attempt must not
                # receive a loose record through the still-open descriptor.
                self._verify_access(state)
                owned_files.publish(self._root / name, record, replace=replace,
                               parent_directory=state.parent(name, create=True))
                self._verify_access(state)
                return
            if not replace and name in document["records"]:
                raise FileExistsError(name)
            if (not isinstance(record, dict)
                    or any(key != name and (key.startswith(name + "/") or name.startswith(key + "/"))
                           for key in document["records"])):
                raise WorkflowError("Invalid or conflicting authoritative attempt record")
            updated["records"] = {**document["records"], name: record}
            owned_files.publish(self._root / _STATE, updated, parent_directory=state.parent(_STATE))
            state.document = updated
            self._verify_access(state)

    def withdraw_cleanup_intent(self, token, selected_path):
        """Withdraw the first path selection when its caller has not started removal."""

        with self.access(write=True) as state:
            name = "cleanup.json"
            intent = self.read(name)
            if (intent is None or intent.get("cleanup") != token or intent.get("state") != "removing"
                    or intent.get("removed_paths") != [] or intent.get("removing_path") != selected_path):
                raise WorkflowError("Cleanup intent changed before withdrawal")
            if state.document["phase"] == "individual":
                # Invalidate derived observations before changing loose evidence.
                publish_state(self, state)
                os.unlink(name, dir_fd=state.directory)
                owned_files.sync_directory(state.directory)
            else:
                remaining = state.document["records"].copy()
                del remaining[name]
                publish_state(self, state, records=remaining)

    def recover_publications(self):
        """Synchronize embedded authority and discard only owned root temporaries.

        Cleanup can recover its atomic writes without completing a pending
        conversion or removing any redundant logical records.
        """
        with self.access(write=True) as state:
            if state.document["phase"] == "individual":
                return
            self._verify_access(state)
            pending = {}
            for name in os.listdir(state.directory):
                if not re.fullmatch(r"\.pending-[0-9a-f]{32}", name):
                    continue
                info = os.stat(name, dir_fd=state.directory, follow_symlinks=False)
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                        or info.st_uid != os.getuid()):
                    raise WorkflowError(f"Unsafe attempt publication temporary: {name}")
                pending[name] = info
            # A prior replacement may be visible despite a failed directory
            # synchronization. Establish durability before discarding leftovers.
            with owned_files._regular_at(state.directory, self._root / _STATE) as fd:
                os.fsync(fd)
            owned_files.sync_directory(state.directory)
            for name, info in pending.items():
                owned_files._unchanged(name, info, os.stat(name, dir_fd=state.directory, follow_symlinks=False))
                os.unlink(name, dir_fd=state.directory)
            owned_files.sync_directory(state.directory)
            self._verify_access(state)

    def _verify_access(self, state):
        # Recheck the pinned directory's current name and persistent lock,
        # including when metadata inspection has evicted the cached handle.
        with owned_files.directory(self._root) as directory:
            opened, current = os.fstat(state.directory), os.fstat(directory)
            if (opened.st_dev, opened.st_ino) != (current.st_dev, current.st_ino):
                raise WorkflowError("Attempt record directory changed during access")
            if state.marker is not None:
                state.marker.verify(directory)
            self._verify_lock(state)

    @staticmethod
    def _verify_lock(state):
        lock = os.stat(_LOCK, dir_fd=state.directory, follow_symlinks=False)
        if owned_files._signature(lock) != owned_files._signature(state.lock):
            raise WorkflowError("Attempt record lock changed during access")

    def version(self):
        """A revision/file identity token for derived, observation-scoped facts."""
        with self.access() as state:
            return owned_files._signature(os.stat(_STATE, dir_fd=state.directory, follow_symlinks=False))

    def compact(self, outcome_name, outcome, *, validate):
        """Consolidate checked Completion; callers revalidate local admission here.

        Producer checks must precede this call, so the callback never nests
        locks for different attempts. This does not enable automatic conversion.
        """
        with self.access(write=True) as state:
            self._verify_access(state)
            validate()
            compact(self, state, self._name(outcome_name), outcome)

    def restore(self):
        """Durably restore individual records before admitting Repair workers."""
        with self.access(write=True) as state:
            self._verify_access(state)
            restore(self, state)

    def exists(self, name):
        """Presence is independent of whether loose evidence is readable."""
        name = self._name(name)
        with self.access() as state:
            if state.document["phase"] != "individual":
                return name in state.document["records"] or any(key.startswith(name + "/") for key in state.document["records"])
            try:
                with state.parent(name) as directory:
                    os.stat((self._root / name).name, dir_fd=directory, follow_symlinks=False)
                return True
            except FileNotFoundError:
                return False

    def names(self, namespace="", *, initializing=False):
        """List immediate logical children, retaining unexpected loose names."""
        namespace = self._name(namespace) if namespace else ""
        with self.access() as state:
            if state.document["phase"] != "individual":
                prefix = namespace + "/" if namespace else ""
                return sorted({name[len(prefix):].split("/")[0] for name in state.document["records"]
                               if name.startswith(prefix)})
            root = self._root / namespace
            if initializing:
                names = owned_files.initialization_entries(root)
            else:
                try:
                    with state.parent(namespace + "/child" if namespace else "child") as directory:
                        names = set(os.listdir(directory))
                except FileNotFoundError:
                    return []
            if namespace:
                return sorted(names)
            return sorted(name for name in names - {_STATE, _LOCK} if not record_guard.reserved(name))


def attempt_ids(task_directory):
    """Enumerate attempt identities without exposing their physical locations."""
    with owned_files.directory(task_directory / "attempts") as directory:
        return sorted(os.listdir(directory))


def observing(function):
    """Group local record reads; the wrapped function must not inspect producers."""
    @wraps(function)
    def observe(store, attempt, *args, **kwargs):
        with observation_cache.observation(), store.records(attempt).access():
            return function(store, attempt, *args, **kwargs)
    return observe
