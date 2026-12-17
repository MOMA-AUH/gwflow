"""Delete unconsumed Internal Retained outputs before discarding Repair sources."""

import os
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


def _detach(parent, path, staged, entry):
    """Keep the original inode open until the move and its new ctime are verified."""
    expected = entry["identity"]
    with owned_files._regular_at(parent, path) as fd:
        _check_parent(parent, path, expected["parent"])
        if output_cleanup.identity_at(parent, path) != expected:
            raise WorkflowError(f"Output changed before removal: {path}")
        owned_files.rename_exclusive(path.name, staged.name, parent, parent)
        moved = os.fstat(fd)
        owned_files._unchanged(path, moved, os.stat(staged.name, dir_fd=parent, follow_symlinks=False))
        entry.update(state="detached", detached_ctime_ns=moved.st_ctime_ns)
        owned_files.sync_directory(parent)
        output_cleanup.detached(path, entry)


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
    staged = output_cleanup.temporary(path, entry)
    with owned_files.directory(path.parent) as parent:
        if entry["state"] == "intent":
            _detach(parent, path, staged, entry)
            cleanup.publish()
            decision = recheck()
            if not decision.resume:
                raise WorkflowError(f"Cannot finish removing {path}: {decision.reason}")
        output_cleanup.detached(path, entry)
        _check_parent(parent, path, entry["identity"]["parent"])
        if decision.resume == "remove":
            expected = {**entry["identity"], "ctime_ns": entry["detached_ctime_ns"]}
            if output_cleanup.identity_at(parent, staged) != expected:
                raise WorkflowError(f"Detached output changed before unlink: {path}")
            os.unlink(staged.name, dir_fd=parent)
        owned_files.sync_directory(parent)
    entry["state"] = "removed"
    output_cleanup.detached(path, entry)
    cleanup.publish()
    output.action = "removed" if decision.resume == "remove" else "already_removed"
    output.reason = "confirmed removal of unused Internal Retained output"
