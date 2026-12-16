"""Recoverable, lossless removal of redundant attempt metadata.

All operations run under the persistent attempt lock. The state document
carries both authority and deletion claims; a visible authority switch is
synchronized again on recovery before any source evidence can be removed.
"""

import errno
import os

from gwf.exceptions import WorkflowError

from gwflow.attempts import record_guard
from gwflow.attempts.record_inventory import PENDING_NAME, inventory, owned_record, remove_claimed
from gwflow.attempts.record_publication import ensure_durable, publish_state
from gwflow.storage import owned_files


def compact(records, state, outcome_name, outcome):
    stage = 'candidate validation'
    try:
        owned_record(records, outcome_name, outcome)
        document = state.document
        if document['phase'] == 'restoring':
            raise WorkflowError('Cannot compact an attempt while restoring individual records')
        claims, collection = inventory(records, state)
        if document['phase'] == 'individual':
            # A second fresh read validates the complete candidate and deletion
            # claims against their sources before switching authority.
            if inventory(records, state) != (claims, collection):
                raise WorkflowError('Compaction source collection changed during validation')
            stage = 'consolidating publication or synchronization'
            collection = {**collection, outcome_name: {**outcome, 'state': 'compacting'}}
            publish_state(records, state, phase='consolidating', records=collection, redundant=claims)
        else:
            for name, value in document['records'].items():
                owned_record(records, name, value)
            source_claims = document.get('redundant', {})
            if not isinstance(source_claims, dict):
                raise WorkflowError('Malformed redundant metadata ownership claims')
            for name, claim in claims.items():
                # Publication temporaries can be left after any atomic write,
                # including late acknowledgements. They are never evidence.
                if not PENDING_NAME.fullmatch(name.split('/')[-1]) and source_claims.get(name) != claim:
                    raise WorkflowError(f'Unrecognized redundant metadata ownership: {name}')
        stage = 'replacement synchronization'
        ensure_durable(records, state)
        # Also synchronize surviving directories: an earlier deletion may have
        # succeeded without its following fsync. This precedes further deletion.
        for name in claims:
            if claims[name].get('directory'):
                with state.parent(name + '/child') as directory:
                    owned_files.sync_directory(directory)
        owned_files.sync_directory(state.directory)
        stage = 'redundant record deletion or directory removal'
        remove_claimed(records, state, claims)
        remaining = {name for name in os.listdir(state.directory) if not record_guard.transient(state.directory, name)}
        if remaining != {'record-state.json', 'records.lock'}:
            raise WorkflowError('Unexpected metadata remains after compaction')
        stage = 'final publication or synchronization'
        collection = {**state.document['records'], outcome_name: outcome}
        publish_state(records, state, phase='compacted', records=collection, redundant={})
        # Atomic publication removes its own temporary after the replace fsync.
        # Establish durability of that removal before returning success.
        owned_files.sync_directory(state.directory)
    except (OSError, WorkflowError) as error:
        cause = error
        while cause.__cause__ is not None:
            cause = cause.__cause__
        full = ' (filesystem full)' if isinstance(cause, OSError) and cause.errno in (errno.ENOSPC, errno.EDQUOT) else ''
        raise WorkflowError(f'Record compaction failed during {stage}{full}: {error}') from error
