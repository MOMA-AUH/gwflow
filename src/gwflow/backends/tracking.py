"""Publish managed tracking and terminal states under the submission lock."""

from gwf.backends.base import TrackingBackend

from gwflow.storage import owned_files


class ManagedTrackingBackend(TrackingBackend):
    def close(self):
        # Keep gwf's changed-only writes and terminal-state cache. The frontend
        # guard covers both publications, including IDs restored from receipts.
        self.ops.close()
        if self._changed:
            owned_files.publish(self._get_state_path(), self._tracked_jobs)
            owned_files.publish(self._get_status_cache_path(),
                           {job: state.value for job, state in self._job_states.items() if state.is_final()})
