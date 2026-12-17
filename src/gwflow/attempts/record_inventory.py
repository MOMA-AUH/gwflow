"""Inventory loose records and remove only claimed metadata under the attempt lock."""

import hashlib
import json
import os
import re
import stat
from collections import Counter

from gwf.exceptions import WorkflowError

from gwflow.attempts import record_guard
from gwflow.storage import owned_files

_UUID = r"[0-9a-f]{32}"
PENDING_NAME = re.compile(r"\.pending-" + _UUID)
_ROOT_RECORDS = {'attempt.json': 'attempt', 'initialization.json': 'initialization',
                 'ready.json': 'ready', 'inputs.json': 'inputs', 'cleanup.json': 'cleanup'}
_GROUP_RECORDS = {
    'operations': {'staging.json': 'staging-directory', 'transfer.json': 'transfer',
                   'manifest.json': 'manifest', 'installed.json': 'installed',
                   'output-cleanup.json': 'output-cleanup',
                   'completion.json': 'completion', 'repair.json': 'repair',
                   'installation.json': 'installation', 'compaction.json': 'compaction'},
    'executions': {'definition.json': 'execution', 'success.json': 'target-success'},
    'admissions': {'intent.json': 'submission-intent', 'ack.json': 'submission-ack',
                   'outcome.json': 'job-outcome', 'rejected.json': 'submission-rejected',
                   'slurm-failure.json': 'slurm-completion-failure'},
    'recoveries': {'recovery.json': 'operator-recovery'},
    'transition-recoveries': {'recovery.json': 'operator-recovery'},
}


def _kind(name):
    parts = name.split('/')
    if len(parts) == 1:
        return _ROOT_RECORDS.get(name)
    if len(parts) == 3 and re.fullmatch(_UUID, parts[1]):
        if parts[0] == 'submissions' and parts[2].endswith('-intent.json'):
            from gwf.utils import is_valid_name
            if is_valid_name(parts[2][:-len('-intent.json')]):
                return 'submission-intent'
        return _GROUP_RECORDS.get(parts[0], {}).get(parts[2])
    return None


def _directory(name):
    parts = name.split('/')
    return (parts[0] in {*_GROUP_RECORDS, 'submissions'}
            and (len(parts) == 1 or len(parts) == 2 and re.fullmatch(_UUID, parts[1])))


def owned_record(records, name, value):
    kind = _kind(name)
    if (kind is None or not isinstance(value, dict)
            or value.get('kind') != 'gwflow.' + kind
            or type(value.get('schema')) is not int or value['schema'] != 1
            or any(value.get(key) != item for key, item in records._identity.items())):
        raise WorkflowError(f'Unsupported record ownership during compaction: {name}')


def inventory(records, state, *, exclude=()):
    """Validate the entire physical collection before performing any deletion."""
    claims, collection, pending, links = {}, {}, [''], {}
    while pending:
        namespace = pending.pop()
        with state.parent(namespace + '/child' if namespace else 'child') as parent:
            for leaf in sorted(os.listdir(parent)):
                if not namespace and (leaf in {'record-state.json', 'records.lock', *exclude}
                                      or state.marker and record_guard.transient(parent, leaf)):
                    continue
                name = namespace + '/' + leaf if namespace else leaf
                info = os.stat(leaf, dir_fd=parent, follow_symlinks=False)
                if info.st_uid != os.getuid():
                    raise WorkflowError(f'Unsupported metadata owner during compaction: {name}')
                if stat.S_ISDIR(info.st_mode) and _directory(name):
                    claims[name] = {'inode': info.st_ino, 'directory': True}
                    pending.append(name)
                    continue
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink not in (1, 2)
                        or not (PENDING_NAME.fullmatch(leaf) or _kind(name))):
                    raise WorkflowError(f'Unsafe or unexpected metadata during compaction: {name}')
                with owned_files._regular_at(parent, records._root / name) as fd:
                    owned_files._unchanged(name, info, os.fstat(fd))
                    with os.fdopen(fd, 'rb', closefd=False) as stream:
                        data = stream.read()
                    owned_files._unchanged(name, info, os.fstat(fd))
                claims[name] = {'inode': info.st_ino, 'sha256': hashlib.sha256(data).hexdigest()}
                links.setdefault((info.st_dev, info.st_ino, info.st_nlink), []).append(name)
                if not PENDING_NAME.fullmatch(leaf):
                    try:
                        value = json.loads(data)
                    except (ValueError, UnicodeError) as error:
                        raise WorkflowError(f'Malformed compaction source: {name}') from error
                    owned_record(records, name, value)
                    collection[name] = value
    for (_, _, count), names in links.items():
        # Exclusive publication links the private temporary to its final name
        # before unlinking it. Support exactly that owned pair, never aliases
        # outside the attempt or two logical records sharing one inode.
        if (len(names) != count or count == 2
                and sum(bool(PENDING_NAME.fullmatch(name.split('/')[-1])) for name in names) != 1):
            raise WorkflowError(f'Unsupported metadata hard links during compaction: {names}')
    return claims, collection


def remove_claimed(records, state, claims, *, verify=None):
    # Children precede parents; validate names/identities again at each boundary.
    links = Counter(claim['inode'] for claim in claims.values() if not claim.get('directory'))
    for name in sorted(claims, key=lambda name: (-name.count('/'), name)):
        (verify or (lambda: records._verify_access(state)))()
        expected = claims[name]
        with state.parent(name) as parent:
            info = os.stat(name.split('/')[-1], dir_fd=parent, follow_symlinks=False)
            if info.st_ino != expected['inode']:
                raise WorkflowError(f'Redundant metadata identity changed: {name}')
            leaf = name.split('/')[-1]
            if expected.get('directory'):
                if not stat.S_ISDIR(info.st_mode):
                    raise WorkflowError(f'Redundant metadata directory changed: {name}')
                # rmdir refuses any unexpected content; never recursively erase.
                try:
                    os.rmdir(leaf, dir_fd=parent)
                except OSError as error:
                    raise WorkflowError(f'Redundant directory removal failed: {name}: {error}') from error
            else:
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != links[info.st_ino]:
                    raise WorkflowError(f'Redundant record changed: {name}')
                with owned_files._regular_at(parent, records._root / name) as fd:
                    with os.fdopen(fd, 'rb', closefd=False) as stream:
                        digest = hashlib.sha256(stream.read()).hexdigest()
                    owned_files._unchanged(name, info, os.fstat(fd))
                if digest != expected['sha256']:
                    raise WorkflowError(f'Redundant record contents changed: {name}')
                owned_files._unchanged(name, info, os.stat(leaf, dir_fd=parent, follow_symlinks=False))
                try:
                    os.unlink(leaf, dir_fd=parent)
                except OSError as error:
                    raise WorkflowError(f'Redundant-file deletion failed: {name}: {error}') from error
            owned_files.sync_directory(parent)
        if not expected.get('directory'):
            links[expected['inode']] -= 1
        # Drop descriptors for directories that may just have been removed.
        state.close()
