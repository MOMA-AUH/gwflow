"""Stage and install complete results after checking current ownership."""

import errno
import os
import shutil
from pathlib import Path
from uuid import uuid4

from gwf.exceptions import WorkflowError

from gwflow.attempts import output_cleanup
from gwflow.attempts.result_recovery import (
    check_source,
    check_transfer_inputs,
    inspect,
    matches_manifest,
    read_manifest,
    result_sources,
)
from gwflow.authoring.dependency_graph import is_composite
from gwflow.storage import owned_files
from gwflow.storage.submission_lock import submission_guard
from gwflow.submissions import activity_checks


def _prepare(store, attempt, previous, removal):
    store.validate_roots(required=("staging", "results"))
    sources = result_sources(store, attempt, check_files=True)
    directory = store.ensure_staging(attempt)
    if previous is not None and owned_files.exists(Path(previous["staging"])):
        owned_files.remove_directory(Path(previous["staging"]), previous["staged_identity"])
    copy = uuid4().hex
    staging = directory / copy
    owned_files.mkdir(staging)
    store.publish(attempt, "transfer.json", "transfer", operation=attempt["operation"], copy=copy,
                  staging=str(staging), destination=str(store.result_dir(attempt)), staged_identity=owned_files.identity(staging),
                  replaces=removal)
    retained = attempt["structure"]["retained"]
    for item in retained.values():
        local, source, destination = item["target"], item["source"], item["path"]
        root = store.execution_dir(attempt, local) / "committed"
        store.validate_roots()
        with owned_files.regular_file(root, source) as source_fd:
            with owned_files.regular_file(staging, destination, create=True) as destination_fd:
                with os.fdopen(os.dup(source_fd), "rb") as reader, os.fdopen(os.dup(destination_fd), "wb") as writer:
                    shutil.copyfileobj(reader, writer)
                    writer.flush()
                observed = sources[local]["outputs"][source]
                try:
                    os.utime(destination_fd, ns=(observed["mtime_ns"], observed["mtime_ns"]))
                except OSError as error:
                    if error.errno not in (errno.ENOTSUP, errno.ENOSYS):
                        raise
                os.fsync(destination_fd)
        check_source(store, attempt, sources, local, source)
    copied = owned_files.metadata(staging, [item["path"] for item in retained.values()], sync=True)
    identities = ({"files": {path: output_cleanup.identity(staging / path) for path in copied}}
                  if "/" in attempt["task"] else {})
    store.publish(attempt, "manifest.json", "manifest", operation=attempt["operation"],
                  sources=sources, retained=retained, outputs=copied, destination=str(store.result_dir(attempt)),
                  copy=copy, staging=str(staging), staged_identity=owned_files.identity(staging),
                  replaces=removal, **identities)
    return read_manifest(store, attempt, sources, store.transfer_ownership(attempt))


def finish(store, attempt):
    if is_composite(attempt["structure"]):
        # Child attempts are producers, including those with no public outputs.
        # The input check verifies their Completion and required compaction.
        store.check_inputs(attempt)
        store.publish(attempt, "completion.json", "completion", operation=attempt["operation"],
                      fingerprint=attempt["fingerprint"], producers=attempt["producers"])
        return
    recovery = inspect(store, attempt)
    manifest = (recovery.manifest if recovery.action in ("install", "complete")
                else _prepare(store, attempt, recovery.ownership, recovery.removal))
    # A resumed Repair may already have removed the old set. The same
    # attempt's readers still need protection before the prepared set appears.
    replacing = recovery.removal is not None or ("repair_from" in attempt and recovery.action != "complete")
    if not replacing:
        _install(store, attempt, recovery, manifest)
    else:
        directory = store.recorded_scheduler_directory(default=str(store.working_dir))
        with submission_guard(directory, store.working_dir, waiting_message=None):
            _install(store, attempt, recovery, manifest, scheduler_dir=directory)


def _check_installation(store, attempt, manifest, *, repair, installed):
    store.validate_roots(required=("results",) if installed else ("results", "staging"))
    if store.current(attempt["task"], attempt["result_dir"]) != attempt:
        raise WorkflowError("Current Task attempt changed before results commit")
    store.validate_result_ownership({attempt["task"]: attempt["result_dir"]})
    check_transfer_inputs(store, attempt, repair=repair, checked_installation=installed)
    if installed:
        if not matches_manifest(store.result_dir(attempt), manifest):
            raise WorkflowError("Installed transfer changed before Completion")
    elif not matches_manifest(Path(manifest["staging"]), manifest):
        raise WorkflowError("Prepared transfer changed before installation")


def _install(store, attempt, recovery, manifest, *, scheduler_dir=None):
    repair = store.repair_intent(attempt)
    installed = recovery.action == "complete"
    _check_installation(store, attempt, manifest, repair=repair, installed=installed)
    if not installed:
        if repair is not None:
            store.publish(attempt, "installation.json", "installation", operation=attempt["operation"],
                          copy=manifest["copy"], staged_identity=manifest["staged_identity"],
                          destination=manifest["destination"], removal=recovery.removal)
        if scheduler_dir is not None:
            activity_checks.require_installation_inactive(store, attempt, scheduler_dir)
            _check_installation(store, attempt, manifest, repair=repair, installed=False)
        if recovery.removal is not None:
            output_cleanup.check_replacement(store, attempt)
            owned_files.remove_directory(store.result_dir(attempt), recovery.removal)
        owned_files.commit_directory(Path(manifest["staging"]), store.result_dir(attempt), expected=manifest["staged_identity"])
    destination_metadata = owned_files.metadata(store.result_dir(attempt), manifest["outputs"])
    store.publish(attempt, "installed.json", "installed", operation=attempt["operation"], outputs=destination_metadata)
    store.publish(attempt, "completion.json", "completion", operation=attempt["operation"], outputs=destination_metadata,
                  producers=attempt["producers"])
