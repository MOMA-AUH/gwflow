"""Delete eligible Internal Retained outputs before discarding Repair sources."""

import os
from contextlib import ExitStack, nullcontext
from uuid import uuid4

from gwf.exceptions import WorkflowError

from gwflow.attempts import output_cleanup
from gwflow.attempts.validation import definition_fingerprint
from gwflow.backends.factory import create_backend
from gwflow.execution import output_eligibility
from gwflow.execution.cleanup_eligibility import CleanupInventory, CleanupObservation
from gwflow.storage import owned_files
from gwflow.supervision.inspection_client import InspectionProcess


def _check_declarations(ctx, workflow, store, inventory):
    """Mappings may depend on imported modules or external configuration."""
    inspection = InspectionProcess((ctx.inspection_options(), ()), module="gwflow.cleanup_snapshot",
                                   command="clean-snapshot")
    try:
        inspection.process.wait()
        snapshot, failure, _ = inspection.outcome()
        if failure:
            raise WorkflowError(f"Cannot recheck cleanup declarations: {failure}")
        definitions = {name: definition_fingerprint(task.structure, task.commands, True)
                       for name, task in inventory.tasks.items()}
        if (snapshot["owner"] != store.owner or snapshot["destinations"] != workflow._result_dirs
                or snapshot["definitions"] != definitions):
            raise WorkflowError("Workflow declarations changed during cleanup, repeat the preview")
    finally:
        inspection.close()


def _check_parent(parent, path, expected):
    with owned_files.directory(path.parent) as current:
        held, fresh = os.fstat(parent), os.fstat(current)
        if held.st_ino != expected or (held.st_dev, held.st_ino) != (fresh.st_dev, fresh.st_ino):
            raise WorkflowError(f"Output directory changed during cleanup: {path.parent}")


def _remove_empty_directory(parent, staged, target):
    current = os.stat(staged.name, dir_fd=parent, follow_symlinks=False)
    if not os.path.samestat(current, os.fstat(target)):
        raise WorkflowError(f"Private cleanup directory changed: {staged}")
    os.rmdir(staged.name, dir_fd=parent)


def _check_source(parent, path, expected):
    _check_parent(parent, path, expected["parent"])
    if output_cleanup.identity_at(parent, path) != expected:
        raise WorkflowError(f"Output changed before removal: {path}")


def _verify_move(parent, path, entry, fd, target, name):
    # Look up the new name first. On shared storage the pinned descriptor
    # can still have a provisional, client-side ctime. Capture the verified
    # ctime before either sync can block, then check it again afterwards.
    moved = os.stat(name, dir_fd=target, follow_symlinks=False)
    owned_files._unchanged(path, moved, os.fstat(fd))
    entry.update(state="detached", detached_ctime_ns=moved.st_ctime_ns)
    if target != parent:
        owned_files.sync_directory(target)
    owned_files.sync_directory(parent)
    staged = output_cleanup.staged_file(path, entry)
    if output_cleanup.identity_at(target, staged) != output_cleanup.staged_identity(entry):
        raise WorkflowError(f"Detached output changed during cleanup: {path}")
    output_cleanup.detached(path, entry)


def _move_into_private_directory(parent, path, staged, entry, fd):
    # Claim the contested name atomically. Never rename over it or reuse a
    # directory from an earlier attempt. The inner name is generated only
    # inside our new, private namespace and is unpublished until the move.
    os.mkdir(staged.name, 0o700, dir_fd=parent)
    with owned_files.directory(staged) as target:
        info = os.fstat(target)
        if info.st_uid != os.geteuid() or info.st_mode & 0o077 or os.listdir(target):
            raise WorkflowError(f"Cannot secure private cleanup directory: {staged}")
        _check_source(parent, path, entry["identity"])
        name = uuid4().hex
        try:
            os.rename(path.name, name, src_dir_fd=parent, dst_dir_fd=target)
        except OSError:
            # A busy file can be retried. Never recursively remove a
            # directory if the move actually took effect despite an error.
            if not os.listdir(target):
                _remove_empty_directory(parent, staged, target)
                owned_files.sync_directory(parent)
            raise
        entry["private"] = {"inode": info.st_ino, "name": name}
        _verify_move(parent, path, entry, fd, target, name)


def _detach(parent, path, entry):
    """Keep the original inode open until the move and its new ctime are verified."""
    staged = output_cleanup.temporary(path, entry)
    with ExitStack() as stack:
        with owned_files._regular_at(parent, path) as reader:
            _check_source(parent, path, entry["identity"])
            try:
                owned_files.rename_exclusive(path.name, staged.name, parent, parent)
            except owned_files.ExclusiveRenameUnavailable:
                # Some filesystems reject cross-directory moves of files open
                # for reading. Pin the same inode before closing the reader.
                fd = os.open(path.name, os.O_PATH | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=parent)
                stack.callback(os.close, fd)
                owned_files._unchanged(path, os.fstat(reader), os.fstat(fd))
            else:
                _verify_move(parent, path, entry, reader, parent, staged.name)
                return
        _move_into_private_directory(parent, path, staged, entry, fd)


def _finish(parent, path, entry, remove_file, cleanup):
    staged = output_cleanup.staged_file(path, entry)
    if entry["state"] == "unlinked" and not owned_files.exists(staged.parent):
        return
    with owned_files.directory(staged.parent) if "private" in entry else nullcontext(parent) as target:
        expected = output_cleanup.staged_identity(entry)
        _check_parent(target, staged, expected["parent"])
        if remove_file:
            if output_cleanup.identity_at(target, staged) != expected:
                raise WorkflowError(f"Detached output changed before unlink: {path}")
            os.unlink(staged.name, dir_fd=target)
        if "private" in entry:
            owned_files.sync_directory(target)
            # Losing the entire directory is not evidence of unlink. Record
            # the empty directory before removing it so retry can distinguish
            # a successful rmdir from displacement of the detached file.
            if os.listdir(target):
                raise WorkflowError(f"Private cleanup directory not empty: {staged.parent}")
            entry["state"] = "unlinked"
            cleanup.publish()
            _check_parent(target, staged, expected["parent"])
            _remove_empty_directory(parent, staged.parent, target)


def remove(store, workflow, attempt, output, ctx):
    output.action, output.reason = "uncertain", "removal interrupted, repeat --delete after checking the error"
    path = output.path
    relative = str(path.relative_to(store.result_dir(attempt)))
    records = store.records(attempt)
    records.recover_publications()
    manifest = store.completion_manifest(attempt)
    if not manifest or store.current(attempt["task"], attempt["result_dir"]) != attempt:
        raise WorkflowError(f"Installation changed before output cleanup: {path}")
    cleanup = output_cleanup.InstallationCleanup(store, attempt, manifest)
    entry = cleanup.files.setdefault(relative, {"state": "intent", "identity": manifest["files"][relative],
                                                "token": uuid4().hex})

    def recheck():
        # Either publication may have blocked. Re-read the selected installation,
        # bindings and admitting schedulers without the preview's caches.
        inventory = CleanupInventory.for_workflow(workflow, store)
        checked = CleanupObservation(attempt, "keep", "")
        with create_backend(ctx.backend, ctx.working_dir, ctx.config) as backend:
            output_eligibility.preview(store, inventory, [checked], backend, ctx)
        # A scheduler query can block while the author changes a public mapping.
        _check_declarations(ctx, workflow, store, inventory)
        cleanup.verify()
        return next(item for item in checked.outputs if item.path == path)

    cleanup.publish()
    decision = recheck()
    if decision.action != "eligible" and not decision.resume:
        output.action, output.reason = decision.action, decision.reason
        if decision.action == "uncertain":
            raise WorkflowError(f"Unresolved output cleanup: {decision.reason}")
        return
    with owned_files.directory(path.parent) as parent:
        if entry["state"] == "intent":
            _detach(parent, path, entry)
            cleanup.publish()
            decision = recheck()
            if not decision.resume:
                raise WorkflowError(f"Cannot finish removing {path}: {decision.reason}")
        output_cleanup.detached(path, entry)
        _check_parent(parent, path, entry["identity"]["parent"])
        _finish(parent, path, entry, decision.resume == "remove", cleanup)
        owned_files.sync_directory(parent)
    entry["state"] = "removed"
    output_cleanup.detached(path, entry)
    cleanup.publish()
    output.action = "removed" if decision.resume == "remove" else "already_removed"
    output.reason = "confirmed removal of Internal Retained output"
