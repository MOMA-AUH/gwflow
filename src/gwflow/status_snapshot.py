"""Acquire serializable status observations in a disposable CLI process."""

import io
import json
import time
from pathlib import Path

import click
from gwf.core import pass_context

from gwflow.authoring.dependency_graph import is_composite
from gwflow.authoring.names import public_job_name
from gwflow.cli.options import command_hints
from gwflow.cli.status import status_selection
from gwflow.cli.workflow_loading import load_workflow
from gwflow.display.activity import observe_activity
from gwflow.planning.inspection import plan_workflow
from gwflow.reports.static_status import Report
from gwflow.reports.task_status import (
    NEXT_ACTIONS,
    observed_job_state,
    selected_rows,
    subtree_selection,
    task_order,
    tree_structure,
)
from gwflow.storage.submission_lock import submission_guard
from gwflow.submissions.log_paths import submission_log_paths


@click.command(name="status")
@click.option("--snapshot-file", "destination", type=click.Path(path_type=Path), required=True, hidden=True)
@click.argument("selectors", nargs=-1)
@pass_context
def capture(ctx, destination, selectors):
    def publish_activity(state):
        path = destination.with_suffix('.activity.json')
        temporary = path.with_suffix('.tmp')
        temporary.write_text(json.dumps(state))
        temporary.replace(path)

    with observe_activity(publish_activity):
        capture_snapshot(ctx, destination, selectors)


def capture_snapshot(ctx, destination, selectors):
    workflow = load_workflow(ctx, cache_parent=destination.parent)
    with submission_guard(ctx.working_dir, workflow.working_dir):
        hints = command_hints()
        matches = status_selection(workflow, selectors, hints)
        plan = plan_workflow(workflow, ctx, selectors=matches)
        names = subtree_selection(plan, matches)
        rows = selected_rows(workflow, plan, names=names, hints=hints, capture_causes=True)
        scheduler_dir = plan.store.recorded_scheduler_directory(default=ctx.working_dir)
        tasks = []
        for row in rows:
            task = row.task
            targets = row.target_progress
            jobs = []
            for local, state in row.jobs.items():
                item = task.submissions.get(local)
                submission = item.submission if item else None
                jobs.append({"local": local, "name": public_job_name(task.name, local), "state": state,
                             "observed_state": observed_job_state(task, local) if submission else state,
                             "requires_repetition": bool(submission and (task.restart_required or local in task.repeated_jobs)),
                             "submission": submission, "backend_id": item.job_id if item else None,
                             "logs": submission_log_paths(scheduler_dir, item.intent) if submission else {}})
            tasks.append({"name": task.name, "instance_key": workflow._naming_at(task.name).key,
                          "in_composition": row.in_composition,
                          "explicit_match": bool(selectors) and task.name in matches,
                          "attempt": task.attempt['attempt'] if task.attempt else None,
                          "state": row.state, "own_state": row.own_state, "cause": row.cause,
                          "composite": is_composite(task.structure), "completed": targets.completed,
                          "total": targets.total, "detail": row.detail, "jobs": jobs,
                          "next_action": NEXT_ACTIONS[task.action], "reason": row.reason,
                          "reason_summary": row.reason_summary, "input_changes": task.input_changes,
                          "reason_details": row.reason_details,
                          "fresh_attempt_required": task.action == 'fresh',
                          "previous_results": str(plan.store.result_dir(task.attempt))
                          if task.restart_required and task.removal is not None else None})
        notices = io.StringIO()
        report = Report(plan.store, plain=True, hints=hints, stream=notices)
        report.workflow_notices(task_order(workflow, plan), rows, include_reasons=True)
        snapshot = {
            "finished": time.time(),
            "storage": {"scheduler_dir": str(ctx.working_dir), "working_dir": str(plan.store.working_dir),
                        "work_root": str(plan.store.locations['work']),
                        "results_root": str(plan.store.locations['results']),
                        "staging_root": str(plan.store.locations['staging'])},
            "total": len(workflow._tasks),
            "has_composites": workflow._has_composites,
            "tasks": tasks,
            "notices": notices.getvalue().strip(),
            **tree_structure(workflow, plan, names),
        }
    destination.write_text(json.dumps(snapshot))


if __name__ == "__main__":
    from gwflow.cli import inspection_main

    inspection_main(capture)
