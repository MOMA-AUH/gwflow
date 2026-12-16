"""Publish and synchronize changes of record authority under the attempt lock."""

import json
import os

from gwf.exceptions import WorkflowError

from gwflow.storage import owned_files


def publish_state(attempt_records, state, **fields):
    attempt_records._verify_access(state)
    updated = {**state.document, 'revision': state.document['revision'] + 1, **fields}
    before = os.stat('record-state.json', dir_fd=state.directory, follow_symlinks=False)
    try:
        owned_files.publish(attempt_records._root / 'record-state.json', updated,
                       parent_directory=state.parent('record-state.json'))
    except (OSError, WorkflowError) as error:
        after = os.stat('record-state.json', dir_fd=state.directory, follow_symlinks=False)
        boundary = ('after replacement; synchronization uncertain' if before.st_ino != after.st_ino
                    else 'before replacement')
        raise WorkflowError(f'Record-state publication failed {boundary}: {error}') from error
    state.document = updated
    attempt_records._verify_access(state)


def ensure_durable(records, state):
    # A previous replacement may be visible despite failed directory fsync.
    with owned_files._regular_at(state.directory, records._root / 'record-state.json') as fd:
        with os.fdopen(fd, closefd=False) as stream:
            if json.load(stream) != state.document:
                raise WorkflowError('Authoritative compaction document changed before synchronization')
        os.fsync(fd)
    owned_files.sync_directory(state.directory)
