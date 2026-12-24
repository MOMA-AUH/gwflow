"""Operation-scoped evidence for individual child-owned files."""

import os
import stat

from gwf.exceptions import WorkflowError

from gwflow.attempts.identifiers import valid_identifier
from gwflow.storage import owned_files


def identity(path):
    """Include the parent for nested destinations. Device numbers are host-local."""
    with owned_files.directory(path.parent) as parent:
        return identity_at(parent, path)


def identity_at(parent, path):
    info = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise WorkflowError(f"Expected a single regular installed file: {path}")
    return {"inode": info.st_ino, "ctime_ns": info.st_ctime_ns, "parent": os.fstat(parent).st_ino,
            "size": info.st_size, "mtime_ns": info.st_mtime_ns}


def valid_files(manifest):
    files = manifest["files"]
    return (valid_identifier(manifest.get("copy")) and isinstance(files, dict)
            and files.keys() == manifest["outputs"].keys()
            and all(isinstance(item, dict) and set(item) == {"inode", "ctime_ns", "parent", "size", "mtime_ns"}
                    and all(type(value) is int for value in item.values())
                    and all(item[key] == manifest["outputs"][path][key] for key in ("size", "mtime_ns"))
                    for path, item in files.items()))


class InstallationCleanup:
    """Bind all cleanup progress to one selected attempt and its exact transfer."""

    def __init__(self, store, attempt, manifest):
        self.store = store
        self.attempt = attempt
        self.manifest = manifest
        self.directory = store.result_dir(attempt)
        self.files = self._progress()

    def _progress(self):
        store, attempt, manifest = self.store, self.attempt, self.manifest
        if not store.exists(attempt, "output-cleanup.json"):
            return {}
        if (not manifest or "files" not in manifest
                or owned_files.exists(self.directory) and not owned_files.same_directory(
                    owned_files.identity(self.directory), manifest["staged_identity"])):
            raise WorkflowError("Missing installation evidence for output cleanup")
        record = store.read(attempt, "output-cleanup.json", "output-cleanup",
                            operation=attempt["operation"], copy=manifest["copy"],
                            installation=manifest["staged_identity"])
        if not record or not isinstance(record.get("files"), dict):
            raise WorkflowError("Invalid output cleanup evidence for this installation")
        for path, entry in record["files"].items():
            if (path not in manifest["outputs"] or not isinstance(entry, dict)
                    or not valid_identifier(entry.get("token"))
                    or entry.get("state") not in ("intent", "detached", "unlinked", "removed")
                    or entry["state"] == "unlinked" and "private" not in entry
                    or not isinstance(entry.get("identity"), dict) or entry["identity"] != manifest["files"].get(path)
                    or entry["state"] != "intent" and type(entry.get("detached_ctime_ns")) is not int):
                raise WorkflowError("Invalid per-file output cleanup evidence")
            if "private" in entry:
                private = entry["private"]
                if (entry["state"] == "intent" or not isinstance(private, dict)
                        or not valid_identifier(private.get("name")) or type(private.get("inode")) is not int):
                    raise WorkflowError("Invalid private cleanup directory evidence")
        return record["files"]

    def removed(self):
        removed = {path for path, entry in self.files.items() if detached(self.directory / path, entry)}
        for path in removed:
            if (self.files[path]["state"] != "removed" and
                    self.store.pending_removal not in ((self.attempt, path), (self.attempt, None))):
                raise WorkflowError("Unconfirmed output cleanup, repeat clean --delete to finish removal")
        return removed

    def publish(self):
        self.store.publish(self.attempt, "output-cleanup.json", "output-cleanup",
                           operation=self.attempt["operation"], copy=self.manifest["copy"],
                           installation=self.manifest["staged_identity"], files=self.files)

    def verify(self):
        store, attempt = self.store, self.attempt
        if (owned_files.read_json(store.owner_path) != store.owner
                or store.current(attempt["task"], attempt["result_dir"]) != attempt
                or store.completion_manifest(attempt) != self.manifest
                or not owned_files.exists(self.directory)
                or self._progress() != self.files):
            raise WorkflowError(f"Installation or cleanup evidence changed before removal: {self.directory}")


def temporary(path, entry):
    return path.with_name(".gwflow-clean-" + entry["token"])


def staged_file(path, entry):
    staged = temporary(path, entry)
    return staged / entry["private"]["name"] if "private" in entry else staged


def staged_identity(entry):
    parent = entry["private"]["inode"] if "private" in entry else entry["identity"]["parent"]
    return {**entry["identity"], "parent": parent, "ctime_ns": entry["detached_ctime_ns"]}


def detached(path, entry):
    """Absence requires proof of a checked rename, never just a deletion intent."""
    expected = entry["identity"]
    if owned_files.identity(path.parent)["inode"] != expected["parent"]:
        raise WorkflowError(f"Output directory changed during cleanup: {path}")
    staged = temporary(path, entry)
    if owned_files.exists(path):
        if entry["state"] != "intent" or owned_files.exists(staged) or identity(path) != expected:
            raise WorkflowError(f"Output changed or was recreated during cleanup: {path}")
        return False
    if entry["state"] == "intent":
        # A rename changes ctime. Without a durably verified move we cannot
        # distinguish it from a later edit or inode reuse under the private name.
        raise WorkflowError(f"Missing output without verified removal: {path}")
    if owned_files.exists(staged):
        if entry["state"] == "removed":
            raise WorkflowError(f"Detached output recreated during cleanup: {path}")
        if "private" in entry:
            private = entry["private"]
            with owned_files.directory(staged) as fd:
                allowed = {private["name"]} if entry["state"] == "detached" else set()
                if os.fstat(fd).st_ino != private["inode"] or set(os.listdir(fd)) - allowed:
                    raise WorkflowError(f"Private cleanup directory changed: {staged}")
        file = staged_file(path, entry)
        if owned_files.exists(file) and identity(file) != staged_identity(entry):
            raise WorkflowError(f"Detached output changed during cleanup: {path}")
    elif "private" in entry and entry["state"] == "detached":
        raise WorkflowError(f"Missing private cleanup directory before confirmed unlink: {staged}")
    return True


def check_replacement(store, attempt):
    """A fresh attempt or Repair must not discard an unresolved installation."""
    if "/" not in attempt["task"]:
        return
    # A fresh selection may still be removing a predecessor's installation.
    # Follow the same ownership chain that protects its recorded readers.
    for owner in store.replacement_attempts(attempt):
        _check_installation(store, owner)


def _check_installation(store, attempt):
    if "repair_from" in attempt and not store.exists(attempt, "completion.json"):
        # Selecting Repair suspends Completion, but the old installation can
        # still be on disk. Its cleanup evidence protects it until removal.
        repair = store.repair_intent(attempt)
        destination = store.result_dir(attempt)
        if not owned_files.exists(destination) or not owned_files.same_directory(
                owned_files.identity(destination), repair["result_identity"]):
            return
        attempt = {**attempt, "operation": repair["previous"]}
    if not store.exists(attempt, "output-cleanup.json"):
        return
    try:
        cleanup = InstallationCleanup(store, attempt, store.completion_manifest(attempt))
        for relative, entry in cleanup.files.items():
            path = cleanup.directory / relative
            # Removal can stop after deleting the empty parent of a cleaned
            # file, including the result directory itself. A substitute parent
            # still needs the ordinary identity check.
            if entry["state"] == "removed" and not owned_files.exists(path.parent):
                continue
            if detached(path, entry) and entry["state"] != "removed":
                raise WorkflowError("repeat clean --delete to finish removal")
    except (WorkflowError, OSError) as error:
        raise WorkflowError(f"Unresolved output cleanup for {attempt['task']}: {error}") from error
