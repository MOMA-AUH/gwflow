"""Stoppable, read-only file operations for the interactive evidence views."""

import json
import sys

from gwflow.attempts.store import Store
from gwflow.authoring.names import public_job_name
from gwflow.browser.log_window import read_log
from gwflow.display.diagnostics import error_message
from gwflow.storage.submission_lock import submission_guard
from gwflow.submissions import observations as job_observations
from gwflow.submissions.log_paths import submission_log_paths


def read_history(task, *, scheduler_dir, **storage):
    with submission_guard(scheduler_dir, storage["working_dir"], waiting_message=None):
        store = Store(**storage)
        log_dir = store.recorded_scheduler_directory(default=scheduler_dir)
        selected = store.recorded_tasks(names={task})
        current = selected[0] if selected else None
        current_id = current['attempt'] if current else None
        attempts = store.recorded_attempts(names={task})
        attempts.sort(key=lambda attempt: (attempt['attempt'] != current_id, attempt['attempt']))
        groups = []
        for attempt in attempts:
            observations = job_observations.observe_submissions(store, attempt, None, 'recorded')
            is_current = attempt['attempt'] == current_id
            if is_current:
                current_submissions = {item.submission for item in job_observations.observe(store, attempt, None, 'recorded').values()}
                observations = [item for item in observations if item.submission not in current_submissions]
            jobs = []
            for item in observations:
                state = {'complete': 'completed', 'cancelled': 'canceled', 'uncertain': 'unknown'}.get(item.state, item.state)
                jobs.append(dict(local=item.local, name=public_job_name(task, item.local), submission=item.submission,
                                 state=state, observed_state=state, recorded_state=item.state,
                                 requires_repetition=False, backend_id=item.job_id,
                                 logs=submission_log_paths(log_dir, item.intent)))
            if jobs or not is_current:
                groups.append(dict(kind='retries' if is_current else 'previous', attempt=attempt['attempt'], jobs=jobs))
    return dict(groups=groups)


if __name__ == '__main__':
    try:
        request = json.loads(sys.argv[1])
        kind = request.pop('kind', 'log')
        if kind == 'log':
            result = read_log(**request)
        elif kind == 'history':
            result = read_history(request['task'], **request['storage'])
        else:
            raise ValueError('Unknown evidence read.')
    except Exception as error:
        result = {'error': error_message(error, 'Evidence read')}
    print(json.dumps(result))
