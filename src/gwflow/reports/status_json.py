"""Build the public status document from captured observations."""

from gwflow.authoring.names import public_job_name
from gwflow.reports.task_status import NEXT_ACTIONS, needs_later_finish, submission_state


def workflow_notices(tasks):
    tasks = list(tasks)
    notices = []

    def add(code, message, affected):
        if affected:
            notices.append({"code": code, "message": message,
                            "task_names": [task.name for task in affected]})

    add("workflow_blocked", "Blocking Tasks prevent new submissions within this Execution scope. "
        "Already active jobs may still be running.", [task for task in tasks if task.action == "blocked"])
    add("upstream_recovery_pending", "Run again after upstream result recovery.",
        [task for task in tasks if task.action == "deferred"])
    add("completion_followup_required", "Run again after the previous queued completion job settles.",
        [task for task in tasks if needs_later_finish(task)])
    add("submission_investigation_required", "Investigate the scheduler and job logs. Establish whole-Task "
        "inactivity, including computation, preparation, and completion jobs, before using gwflow recover. "
        "Cancellation requests alone do not establish inactivity. Recovery is not necessarily required "
        "and this notice does not establish that it is safe.",
        [task for task in tasks if any(item.state == "uncertain" for item in task.submissions.values())])
    return notices


def job_records(row):
    states = dict(row.jobs)
    states.update({local: submission_state(item) for local, item in row.task.submissions.items()
                   if local not in states and item.state in ("active", "uncertain")})
    jobs = []
    for local, state in states.items():
        item = row.task.submissions.get(local)
        submission = item.submission if item else None
        jobs.append({"name": public_job_name(row.task.name, local), "submission_name": submission,
                     "backend_id": str(item.job_id) if item and item.job_id is not None else None,
                     "state": state, "observed_state": submission_state(item) if submission else None,
                     "in_current_definition": local in row.jobs})
    return jobs


def status_document(rows, tasks, *, details=False):
    return {"schema_version": 1, "tasks": [
        {"name": row.task.name,
         "attempt_id": row.task.attempt["attempt"] if row.task.attempt else None,
         "state": row.state, "next_action": NEXT_ACTIONS[row.task.action].lower(),
         "progress": {"completed": row.completed, "total": row.total},
         "reason": {"code": row.task.reason_code, "message": row.task.reason},
         **({"jobs": job_records(row)} if details else {})}
        for row in rows], "notices": workflow_notices(tasks)}
