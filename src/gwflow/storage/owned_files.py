"""Non-following, directory-relative operations for owned managed storage."""

import ctypes
import errno
import json
import os
import re
import stat
import sys
import time
from collections import OrderedDict
from contextlib import ExitStack, contextmanager, nullcontext
from contextvars import ContextVar
from pathlib import Path
from uuid import uuid4

from gwf.exceptions import WorkflowError

from gwflow.inspection import observation_cache
from gwflow.storage.relative_paths import relative_path

_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_RENAME_NOREPLACE = 1
_existing_roots = ContextVar("gwflow_existing_storage_roots", default=())


# Linux openat2 resolves *all* components without following links. Use
# only ABIs with this syscall number and the standard three-u64 open_how.
_SYS_OPENAT2 = 437
_RESOLVE_NO_SYMLINKS = 0x04
_AT_FDCWD = -100
_syscall = (ctypes.CDLL(None, use_errno=True).syscall
            if sys.platform == "linux" and os.uname().machine in ("aarch64", "x86_64")
            and ctypes.sizeof(ctypes.c_void_p) == 8 else None)
_submission_root: ContextVar[Path | None] = ContextVar("gwflow_submission_root", default=None)


@contextmanager
def submission_directories(root):
    """Anchor short record observations at the managed bookkeeping root."""
    token = _submission_root.set(root)
    try:
        yield
    finally:
        _submission_root.reset(token)


def _openat2(path, syscall):
    how = (ctypes.c_uint64 * 3)(_DIRECTORY_FLAGS, 0, _RESOLVE_NO_SYMLINKS)
    fd = syscall(_SYS_OPENAT2, _AT_FDCWD, os.fsencode(path), how, ctypes.sizeof(how))
    if fd >= 0:
        return fd
    error = ctypes.get_errno()
    if error in (errno.ENOSYS, errno.EPERM, errno.ENAMETOOLONG, errno.EINTR):
        # Walk on older kernels, under syscall filters, or for long paths.
        # After an interruption use os.open, which handles retries.
        return None
    if error in (errno.ELOOP, errno.ENOTDIR):
        raise WorkflowError(f"Managed directory contains a symlink or non-directory: {path}")
    raise OSError(error, os.strerror(error), str(path))


@contextmanager
def preserve_roots(roots):
    """Only explicit storage initialization may create the managed roots themselves."""
    token = _existing_roots.set(tuple(roots))
    try:
        yield
    finally:
        _existing_roots.reset(token)


def sync_directory(fd):
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP):
            raise


def _open_component(part, parent, path):
    try:
        return os.open(part, _DIRECTORY_FLAGS, dir_fd=parent)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise WorkflowError(f"Managed directory contains a symlink or non-directory: {path}") from exc
        raise


@contextmanager
def directory(path, *, create=False):
    """Open a directory without following links in any component."""
    path = Path(path)
    if not path.is_absolute():
        raise WorkflowError(f"Managed location must be absolute: {path}")
    if ".." in path.parts or "\0" in str(path):
        raise WorkflowError(f"Invalid managed directory: {path}")
    if _syscall is not None:
        try:
            opened = _openat2(path, _syscall)
        except FileNotFoundError:
            if not create:
                raise
            opened = None
        if opened is not None:
            try:
                yield opened
            finally:
                os.close(opened)
            return
    # Descendant writers may create entries below a root, never its missing
    # ancestors. Opening each protected component makes an offline root fail closed.
    protected_depth = 0
    if create:
        protected_depth = max((len(root.parts) - 1 for root in _existing_roots.get()
                               if path.is_relative_to(root)), default=0)
    fd = os.open("/", _DIRECTORY_FLAGS)
    try:
        for depth, part in enumerate(path.parts[1:], 1):
            if create and depth > protected_depth:
                try:
                    os.mkdir(part, dir_fd=fd)
                    sync_directory(fd)
                except FileExistsError:
                    pass
            child = _open_component(part, fd, path)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


class _ReadDirectories:
    """Bounded handles, with current no-follow ancestry checked on every use."""

    # Leave eight of the directory-handle budget for attempt-local sessions.
    # Those handles must close before releasing the attempt's record lock.
    limit = 56

    def __init__(self):
        self.handles = OrderedDict()
        self.ancestry = {}
        self.root = _submission_root.get()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        for fd, _ in self.handles.values():
            os.close(fd)
        self.handles.clear()
        self.ancestry.clear()

    def borrow(self, path):
        if path not in self.handles:
            return self.open(path)
        self.handles.move_to_end(path)
        return self.handles[path][0]

    def components(self, path):
        if path not in self.ancestry:
            # Resolve the shared prefix in one no-symlink lookup. Retain
            # every component below it, including the attempt's parents.
            chain = [path]
            for parent in path.parents:
                if chain[-1] == self.root:
                    break
                chain.append(parent)
            self.ancestry[path] = list(reversed(chain))
        return self.ancestry[path]

    def _retain(self, path, fd):
        try:
            info = os.fstat(fd)
            self.handles[path] = fd, (info.st_dev, info.st_ino)
        except BaseException:
            os.close(fd)
            raise
        if len(self.handles) > self.limit:
            _, (old, _) = self.handles.popitem(last=False)
            os.close(old)

    def open(self, path):
        parent = None
        for current in self.components(path):
            part = current.name or "/"
            if current in self.handles:
                fd, identity = self.handles[current]
                if current == self.root:
                    with directory(current) as opened:
                        info = os.fstat(opened)
                else:
                    info = os.stat(part, dir_fd=parent, follow_symlinks=False)
                if not stat.S_ISDIR(info.st_mode) or (info.st_dev, info.st_ino) != identity:
                    raise WorkflowError(f"Managed directory changed while observing evidence: {current}")
                self.handles.move_to_end(current)
            else:
                if current == self.root:
                    with directory(current) as opened:
                        fd = os.dup(opened)
                else:
                    fd = _open_component(part, parent, path)
                self._retain(current, fd)
            parent = fd
        assert parent is not None
        return parent


@contextmanager
def _read_directory(path, *, recheck=False, write=False):
    path = Path(path)
    if not path.is_absolute() or ".." in path.parts:
        raise WorkflowError(f"Invalid managed directory: {path}")
    reader = observation_cache.resource("directories", _ReadDirectories)
    with ExitStack() as handles:
        if write and _submission_root.get() is not None and reader is None:
            # Pin the ancestry for this exclusive access only. Even moving
            # the original attempt into a replacement parent must fail.
            reader = handles.enter_context(_ReadDirectories())
        if reader is None and not recheck:
            with directory(path) as fd:
                yield fd
            return
        if reader is not None and len(reader.components(path)) > reader.limit:
            reader = None
        fd = reader.borrow(path) if reader is not None else handles.enter_context(directory(path))
        expected = os.fstat(fd)
        yield fd
        # The cache can evict a borrowed handle while evidence is being
        # inspected. Always compare against the original identity.
        current = reader.open(path) if reader is not None else handles.enter_context(directory(path))
        observed = os.fstat(current)
        if (expected.st_dev, expected.st_ino) != (observed.st_dev, observed.st_ino):
            raise WorkflowError(f"Managed directory changed while observing evidence: {path}")


def identity(path):
    """Track a directory within trusted storage; device numbers are host-local."""
    with _read_directory(path) as fd:
        info = os.fstat(fd)
        return {"inode": info.st_ino}


def valid_identity(value):
    return (isinstance(value, dict) and set(value) == {"inode"}
            and type(value["inode"]) is int and value["inode"] >= 0)


def same_directory(left, right):
    """Only matching current-format identities establish directory ownership."""
    return valid_identity(left) and valid_identity(right) and left == right


def exists(path):
    try:
        with _read_directory(Path(path).parent) as fd:
            os.stat(Path(path).name, dir_fd=fd, follow_symlinks=False)
        return True
    except FileNotFoundError:
        return False


def mkdir(path):
    with directory(path, create=True):
        pass


@contextmanager
def regular_file(root, relative, *, create=False):
    path = Path(root) / relative_path(relative)
    with directory(path.parent, create=create) as parent:
        with _regular_at(parent, path, create=create) as fd:
            yield fd
            if create:
                sync_directory(parent)


@contextmanager
def _regular_at(parent, path, *, create=False, expected=None):
    flags = os.O_NOFOLLOW | os.O_CLOEXEC
    flags |= (os.O_WRONLY | os.O_CREAT | os.O_EXCL) if create else os.O_RDONLY | os.O_NONBLOCK
    # BeeGFS can briefly miss an entry between stat and open. Only retry
    # a read pinned to the original signature, never an exclusive create.
    delays = iter((0.002, 0.004, 0.008, 0.016, 0.032)) if expected is not None and not create else iter(())
    while True:
        try:
            fd = os.open(path.name, flags, 0o600, dir_fd=parent)
            break
        except OSError as exc:
            delay = next(delays, None) if exc.errno == errno.ENOENT else None
            if delay is None:
                raise WorkflowError(f"Cannot open regular managed file {path}: {exc}") from exc
            time.sleep(delay)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise WorkflowError(f"Managed output must be a regular file: {path}")
        _unchanged(path, expected, info)
        yield fd
    finally:
        os.close(fd)


def _signature(info):
    # Device numbers identify observations only in this process, never owners.
    return (info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _unchanged(path, expected, observed):
    if expected is not None and _signature(expected) != _signature(observed):
        raise WorkflowError(f"Managed file changed while observing evidence: {path}")


def _observed_file(path, kind, read, *, parent_directory=None, select=None):
    with parent_directory if parent_directory is not None else _read_directory(path.parent) as parent:
        if not observation_cache.active():
            return observation_cache.reuse(kind, None, lambda: read(parent, None), select=select)
        try:
            info = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
        except OSError:
            # Preserve the reader's missing-file/error semantics and permit
            # publication after this absent observation to be seen immediately.
            return observation_cache.reuse(kind, None, lambda: read(parent, None), refresh=True, select=select)
        return observation_cache.reuse(kind, (str(path), _signature(info)), lambda: read(parent, info), select=select)


def metadata(root, filenames, *, sync=False):
    result = {}
    for filename in filenames:
        path = Path(root) / relative_path(filename)
        def read(parent, expected):
            with _regular_at(parent, path) as fd:
                info = os.fstat(fd)
                _unchanged(path, expected, info)
                if sync:
                    os.fsync(fd)
                return {"size": info.st_size, "mtime_ns": info.st_mtime_ns}
        if sync:
            # Durability checks must always reach the filesystem.
            with directory(path.parent) as parent:
                result[filename] = read(parent, None)
        else:
            result[filename] = _observed_file(path, "managed-metadata", read)
    return result


def file_set(root):
    """List regular files with at most two transient directory descriptors."""
    files, pending = set(), [()]
    with _read_directory(root) as anchor:
        while pending:
            parts = pending.pop()
            parent = anchor
            try:
                # Reopen relative to the pinned root; retaining a recursive
                # stack would make descriptor use grow with output depth.
                for part in parts:
                    child = os.open(part, _DIRECTORY_FLAGS, dir_fd=parent)
                    if parent != anchor:
                        os.close(parent)
                    parent = child
                for name in os.listdir(parent):
                    relative = (*parts, name)
                    info = os.stat(name, dir_fd=parent, follow_symlinks=False)
                    if stat.S_ISDIR(info.st_mode):
                        pending.append(relative)
                    elif stat.S_ISREG(info.st_mode):
                        files.add("/".join(relative))
                    else:
                        raise WorkflowError(f"Non-regular retained output: {'/'.join(relative)}")
            finally:
                if parent != anchor:
                    os.close(parent)
    return files


def read_json(path, *, parent_directory=None, validate=None, select=None):
    """Read current evidence, optionally validating once and copying a selection.

    Validators and selectors are private readers and must not mutate evidence.
    Validation belongs to the cached document; selection runs on every lookup.
    """
    path = Path(path)
    def read(parent, expected):
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        with os.fdopen(fd) as stream:
            info = os.fstat(stream.fileno())
            _unchanged(path, expected, info)
            if not stat.S_ISREG(info.st_mode):
                return None
            value = json.load(stream)
            return value if (isinstance(value, dict)
                             and (validate is None or validate(value))) else None
    try:
        kind = "json" if validate is None else ("json", validate)
        return _observed_file(path, kind, read, parent_directory=parent_directory, select=select)
    except (FileNotFoundError, ValueError, UnicodeError):
        return None
    except OSError as exc:
        raise WorkflowError(f"Cannot read managed evidence {path}: {exc}") from exc


@contextmanager
def unchanged_files(directory, *names):
    """Detect replacement, removal or publication without reopening evidence."""
    def signature(name):
        try:
            return _signature(os.stat(name, dir_fd=directory, follow_symlinks=False))
        except FileNotFoundError:
            return None

    expected = {name: signature(name) for name in names}
    yield
    for name, previous in expected.items():
        if signature(name) != previous:
            raise WorkflowError(f"Managed file changed while observing evidence: {name}")


@contextmanager
def stable_json(path):
    """Check that the file naming a selected record survives the lookup unchanged."""
    with ExitStack() as checks:
        try:
            parent = checks.enter_context(_read_directory(path.parent))
        except FileNotFoundError:
            yield None
            return
        checks.enter_context(unchanged_files(parent, path.name))
        yield read_json(path, parent_directory=nullcontext(parent))


def publish(path, record, *, replace=True, parent_directory=None):
    path = Path(path)
    with parent_directory if parent_directory is not None else directory(path.parent, create=True) as parent:
        temporary = ".pending-" + uuid4().hex
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                     0o600, dir_fd=parent)
        try:
            with os.fdopen(fd, "w") as stream:
                json.dump(record, stream, sort_keys=True)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            if replace:
                os.replace(temporary, path.name, src_dir_fd=parent, dst_dir_fd=parent)
            else:
                os.link(temporary, path.name, src_dir_fd=parent, dst_dir_fd=parent, follow_symlinks=False)
            sync_directory(parent)
        finally:
            try:
                os.unlink(temporary, dir_fd=parent)
            except FileNotFoundError:
                pass


def initialization_entries(path):
    """Ignore only regular private files left by an interrupted publication."""
    with directory(path) as parent:
        entries = set(os.listdir(parent))
    for name in list(entries):
        if re.fullmatch(r"\.pending-[0-9a-f]{32}", name):
            # Never read these as evidence, select them, or delete them here.
            metadata(path, [name])
            entries.remove(name)
    return entries


class ExclusiveRenameUnavailable(WorkflowError):
    """The runtime or filesystem cannot perform RENAME_NOREPLACE."""


def rename_exclusive(source, destination, src, dst):
    # Linux RENAME_NOREPLACE makes the absence check part of the rename.
    rename = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if rename is None:
        raise ExclusiveRenameUnavailable("The runtime lacks renameat2")
    if rename(src, os.fsencode(source), dst, os.fsencode(destination), _RENAME_NOREPLACE):
        error = ctypes.get_errno()
        if error in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP):
            raise ExclusiveRenameUnavailable(f"Atomic no-replace rename unavailable: {os.strerror(error)}")
        raise OSError(error, os.strerror(error), destination)


def commit_directory(source, destination, *, expected=None, exclusive=False):
    source, destination = Path(source), Path(destination)
    with directory(source) as staged:
        info = os.fstat(staged)
        if expected is not None and not same_directory({"inode": info.st_ino}, expected):
            raise WorkflowError(f"Managed staging ownership changed: {source}")
        sync_directory(staged)
    with directory(source.parent) as src, directory(destination.parent, create=True) as dst:
        # Refuse existing destinations; never merge file sets or adopt them.
        try:
            os.stat(destination.name, dir_fd=dst, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            raise WorkflowError(f"Managed destination already exists: {destination}")
        current = os.stat(source.name, dir_fd=src, follow_symlinks=False)
        if (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino):
            raise WorkflowError(f"Managed staging changed before commit: {source}")
        if exclusive:
            try:
                rename_exclusive(source.name, destination.name, src, dst)
            except ExclusiveRenameUnavailable as exc:
                raise WorkflowError(
                    f"Cannot install {destination}: atomic no-replace directory rename is required. "
                    "Keep the pending directory and retry with RENAME_NOREPLACE support on this filesystem."
                ) from exc
            except FileExistsError as exc:
                raise WorkflowError(f"Managed destination already exists: {destination}") from exc
        else:
            os.rename(source.name, destination.name, src_dir_fd=src, dst_dir_fd=dst)
        sync_directory(src)
        sync_directory(dst)


def remove_directory(path, expected):
    """Remove an owned directory without following links; return whether it was removed."""
    path = Path(path)
    with directory(path.parent) as parent:
        try:
            child = os.open(path.name, _DIRECTORY_FLAGS, dir_fd=parent)
        except FileNotFoundError:
            return False
        except OSError as error:
            raise WorkflowError(f"Cannot remove managed directory {path}: {error}") from error
        try:
            info = os.fstat(child)
            if not same_directory({"inode": info.st_ino}, expected):
                raise WorkflowError(f"Managed directory ownership changed before removal: {path}")
            _remove_contents(child)
            current = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
            if (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino):
                raise WorkflowError(f"Managed directory changed during removal: {path}")
            os.rmdir(path.name, dir_fd=parent)
            sync_directory(parent)
            return True
        finally:
            os.close(child)


def _remove_contents(parent):
    for name in os.listdir(parent):
        info = os.stat(name, dir_fd=parent, follow_symlinks=False)
        if stat.S_ISDIR(info.st_mode):
            child = os.open(name, _DIRECTORY_FLAGS, dir_fd=parent)
            try:
                opened = os.fstat(child)
                if (opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino):
                    raise WorkflowError("Managed child directory changed before removal")
                _remove_contents(child)
                current = os.stat(name, dir_fd=parent, follow_symlinks=False)
                if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
                    raise WorkflowError("Managed child directory changed during removal")
            finally:
                os.close(child)
            os.rmdir(name, dir_fd=parent)
        else:
            os.unlink(name, dir_fd=parent)
        sync_directory(parent)
