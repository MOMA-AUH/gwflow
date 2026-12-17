"""Remove eligible work under a durable cleanup intent."""

from pathlib import Path
from uuid import uuid4

from gwflow.execution.cleanup_eligibility import observe
from gwflow.storage import owned_files


def remove(store, observation, ctx):
    """Keep invocation receipts visible even when removal cannot finish."""
    def recheck():
        return observe(store, observation.attempt, None, ctx, explicit=observation.explicit)

    try:
        checked = recheck()
        observation.action, observation.reason = checked.action, checked.reason
        observation.directories, observation.paths_error = checked.directories, checked.paths_error
        if observation.action in ("eligible", "removed"):
            store.records(observation.attempt).recover_publications()
        if observation.action != "eligible":
            return observation
        attempt = observation.attempt
        record = store.cleanup_record(attempt)
        token = record["cleanup"] if record else uuid4().hex
        fields = dict(cleanup=token, operation=attempt["operation"], executions=attempt["executions"],
                      directories=observation.directories)
        progress = list(record.get("removed_paths", [])) if record else []
        pending = record.get("removing_path") if record else None

        def publish(state="removing"):
            store.publish(attempt, "cleanup.json", "cleanup", state=state,
                          removed_paths=progress, removing_path=pending, **fields)

        if not observation.explicit:
            publish()
        for path, identity in observation.directories.items():
            store.validate_roots()
            if owned_files.exists(path):
                # The durable path selection can take time. Observe activity
                # after it has been published, just before removing the directory.
                pending = path
                publish()
                rechecked = recheck()
                if rechecked.action != "eligible":
                    if record is None and not progress:
                        # This invocation selected its first path and has not
                        # started removing it. Leave its Repair sources usable.
                        store.validate_roots()
                        store.records(attempt).withdraw_cleanup_intent(token, path)
                    observation.action, observation.reason = rechecked.action, rechecked.reason
                    observation.paths_error = rechecked.paths_error
                    return observation
                observation.removing_path = path
                if owned_files.remove_directory(path, identity):
                    observation.removed_paths.append(path)
                progress.append(path)
                pending = None
                publish()
                observation.removing_path = None
            elif pending == path:
                # A crash after rmdir can precede parent synchronization. An
                # absent pathname alone does not establish durable removal.
                with owned_files.directory(Path(path).parent) as parent:
                    owned_files.sync_directory(parent)
                progress.append(path)
                pending = None
                publish()
        publish("removed")
        store.records(attempt).recover_publications()
        observation.action = "removed"
        observation.reason = ("removed owned disposable work, public results and bookkeeping preserved" if observation.outputs
                              else "removed owned disposable work; results and bookkeeping preserved")
        return observation
    except BaseException as error:
        observation.action, observation.reason = "failed", str(error) or type(error).__name__
        raise
