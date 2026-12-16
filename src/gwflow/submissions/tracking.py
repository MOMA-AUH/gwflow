"""Restore tracked IDs from exact submission evidence."""

from gwf.backends.base import TrackingBackend

from gwflow.submissions.observations import backend_identity


def restore_job(backend, submission, job_id):
    # gwf 3 persists tracking only after a change. The frontend guard covers
    # this restoration and close(), so it cannot overwrite a later admission.
    if backend._tracked_jobs.get(submission) != job_id:
        backend._tracked_jobs[submission] = job_id
        backend._changed = True


def restore_tracking(backend, name, observations):
    """Restore known IDs only during run, so gwf can encode dependency IDs."""
    if isinstance(backend, TrackingBackend):
        for observation in observations.values():
            if (observation.job_id is not None and observation.state != "uncertain"
                    and observation.intent["backend"] == backend_identity(backend, name)):
                restore_job(backend, observation.submission, observation.job_id)
