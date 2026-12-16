"""Manage bounded directory handles within a locked attempt."""

import os
import stat
from collections import OrderedDict
from contextlib import contextmanager

from gwf.exceptions import WorkflowError

from gwflow.storage import owned_files


class RecordAccess:
    """Keep child descriptors bounded and confined to one held attempt lock."""

    def __init__(self, document, directory, lock, *, marker=None):
        self.document = document
        self.directory = directory
        self.lock = lock
        self.marker = marker
        self.children = OrderedDict()

    def close(self):
        for fd, _ in self.children.values():
            os.close(fd)
        self.children.clear()

    def _parent(self, name, *, create=False):
        directory, parts = self.directory, []
        for part in name.split("/")[:-1]:
            parts.append(part)
            key = "/".join(parts)
            if key in self.children:
                fd, expected = self.children[key]
                current = os.stat(part, dir_fd=directory, follow_symlinks=False)
                if (not stat.S_ISDIR(current.st_mode)
                        or (current.st_dev, current.st_ino) != expected):
                    raise WorkflowError("Managed record directory changed during observation")
                self.children.move_to_end(key)
            else:
                if create:
                    try:
                        os.mkdir(part, dir_fd=directory)
                        owned_files.sync_directory(directory)
                    except FileExistsError:
                        pass
                fd = os.open(part, owned_files._DIRECTORY_FLAGS, dir_fd=directory)
                info = os.fstat(fd)
                self.children[key] = fd, (info.st_dev, info.st_ino)
                if len(self.children) > 8:
                    _, (old, _) = self.children.popitem(last=False)
                    os.close(old)
            directory = fd
        return directory

    @contextmanager
    def parent(self, name, *, create=False):
        yield self._parent(name, create=create)
        self._parent(name)
