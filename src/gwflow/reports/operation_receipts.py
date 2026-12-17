"""Report only the outcomes known to this invocation."""

import shlex
from collections import Counter

import click
from rich.text import Text

from gwflow.authoring.names import public_job_name
from gwflow.reports.output import ReportOutput

CLEANUP_LABELS = {"eligible": "Eligible", "removed": "Removed", "already_removed": "Already removed",
                  "keep": "Kept", "blocked": "Blocked", "failed": "Failed", "partial": "Partly removed",
                  "uncertain": "Uncertain", "not_processed": "Not processed", "unassessed": "Not assessed"}


CANCELLATION_DESCRIPTIONS = {
    "foreign_active": "Active on the admitting Slurm backend. Select it with '-b slurm' before 'cancel'.",
    "recorded_success": "Recorded successful work; live state unavailable.",
    "recorded_failure": "Recorded failure; live state unavailable.",
    "recorded_cancellation": "Recorded cancellation. Current inactivity is unverified.",
    "not_admitted": "Not admitted",
    "preview": "Would request cancellation",
    "unconfirmed": "Request outcome unconfirmed",
    "requested": "Cancellation requested; job may still be stopping",
}


class OperationReceipts(ReportOutput):
    def recovery(self, name, attempt, outcomes, *, declared=True, unavailable=None, interrupted=False):
        resolved = [item for item in outcomes if item.confirmed]
        self.status_line(f"Task {name}", style="bold cyan")
        if resolved or interrupted:
            self.status_line(f"  Resolved {len(resolved)} submission{'s' if len(resolved) != 1 else ''}.")
        else:
            self.status_line("  No unresolved submissions.")
        self.status_line("  Whole-Task inactivity asserted by the operator.")
        self.status_line(f"  Attempt: {attempt['attempt'] if attempt else 'no recorded attempt'}")
        for item in outcomes:
            label = "Resolved submission" if item.confirmed else "Resolution unconfirmed:"
            self.status_line(f"  {label} {item.submission}")
        if interrupted:
            self.status_line("  Recovery interrupted; remaining resolutions were not confirmed by this invocation.")
        if unavailable:
            self.status_line(f"  Backend observations unavailable: {unavailable}; relying on the whole-Task inactivity assertion.")
        self.status_line("  No jobs submitted or canceled.")
        self.status_line("  Recovery does not establish successful computation.")
        if interrupted:
            self.status_line("Investigate the error and establish whole-Task inactivity before repeating recovery.")
        elif declared:
            self.status_line("Next: inspect the execution plan")
            click.echo("  " + shlex.join(self.hints("run", name, "--dry-run")), color=False, file=self.stream)
        else:
            self.status_line("Restore this Task's declaration before using the run preview or ordinary run.")

    def cleanup(self, observations, names, *, delete=False, interrupted=False):
        removed = any(item.removed_paths or any(output.action == "removed" for output in item.outputs)
                      for item in observations)
        self._cleanup_summary(observations, removed, delete, interrupted)
        if not delete:
            self.status_line("No files removed. Use --delete to remove eligible work.")
            if any(item.outputs for item in observations):
                self.status_line("--delete also removes eligible unused Internal Retained outputs.")
        elif not removed and not any(item.removing_path or any(output.action == "uncertain" for output in item.outputs)
                                     for item in observations):
            self.status_line("No files removed.")
        if any(item.explicit for item in observations):
            self.status_line("Explicit-attempt cleanup discards successful intermediate progress, diagnostics within work, "
                             "and repair sources; incomplete computation will need a fresh attempt. "
                             "Retained results and logs are preserved.")
        by_task = {name: [] for name in names}
        for item in observations:
            by_task.setdefault(item.attempt["task"], []).append(item)
        for name, attempts in sorted(by_task.items()):
            if not attempts:
                self.status_line(f"Task {name}: no recorded work")
                continue
            self.status_line(f"Task {name}", style="bold")
            for item in attempts:
                self._cleanup_attempt(item)

    def _cleanup_summary(self, observations, removed, delete, interrupted):
        def summarize(actions):
            counts = Counter(actions)
            return ", ".join(f"{counts[action]} {CLEANUP_LABELS[action].lower()}"
                             for action in CLEANUP_LABELS if counts[action])

        summary = summarize(item.outcome for item in observations) or "no recorded attempts"
        outputs = summarize(output.action for item in observations for output in item.outputs)
        incomplete = any(item.outcome in ("failed", "blocked", "partial", "not_processed", "unassessed") for item in observations)
        heading = ("Partial cleanup" if delete and removed and incomplete else
                   "Cleanup interrupted" if interrupted else "Cleanup outcomes" if delete else
                   "Work cleanup preview" if outputs else "Cleanup preview")
        self.status_line(heading + " — " + summary, style="bold cyan")
        if outputs:
            self.status_line("Retained outputs — " + outputs, style="bold cyan")

    def _cleanup_attempt(self, item):
        attempt = item.attempt
        workspace = self.store.workspace(attempt)
        self.status_line(f"  {CLEANUP_LABELS[item.outcome]} — {item.reason}")
        self.status_line(f"    Attempt: {attempt['attempt']}")
        self.status_line(f"    Workspace: {workspace}")
        self.status_line(f"    Staging group: {self.store.locations['staging'] / attempt['attempt']}")
        for path in item.directories:
            if path != str(workspace):
                self.status_line(f"    Staging: {path}")
        if item.paths_error:
            self.status_line(f"    Staging paths unavailable: {item.paths_error}")
        for output in item.outputs:
            self.status_line(f"    Output {output.path}: {CLEANUP_LABELS[output.action]} — {output.reason}")
        for path in item.removed_paths:
            self.status_line(f"    Known removed: {path}")
        if item.removing_path:
            self.status_line(f"    Removal outcome unconfirmed: {item.removing_path}; may be partly removed")
        if item.outcome in ("failed", "partial", "blocked") and (item.removed_paths or item.removing_path):
            for path in item.directories:
                if path not in item.removed_paths and path != item.removing_path:
                    self.status_line(f"    Not confirmed removed here: {path}")

    def cancellations(self, name, attempt, outcomes, *, removed="", details=False, interrupted=False, total=None):
        counts = Counter((item.state, item.observation.backend_state if item.state == "inactive" else None)
                         for item in outcomes)
        idle = all(item.state in ("inactive", "recorded_success", "recorded_failure", "not_admitted")
                   for item in outcomes)
        heading = ("Cancellation interrupted" if interrupted else
                   "No admitted work to cancel" if idle else "Cancellation outcomes")
        self.status_line(f"Task {name}: {heading}{removed}", style="bold cyan")
        self._cancellation_counts(counts)
        if interrupted:
            remaining = total - len(outcomes) if total is not None else None
            self.status_line(f"  {remaining} jobs not processed" if remaining is not None else
                             "  Submission enumeration incomplete; remaining jobs unknown")
            self.status_line("  Already accepted requests were not rolled back; jobs may still be stopping.")
        if attempt is not None and (details or any(item.diagnostic for item in outcomes)):
            self.status_line(f"  Attempt: {attempt['attempt']}")
        for item in outcomes:
            if len(counts) != 1 or item.diagnostic or details or item.state in ("preview", "requested"):
                self._cancellation_detail(name, item)

    def _cancellation_counts(self, counts):
        for (state, backend_state), count in counts.items():
            suffix = "s" if count != 1 else ""
            if state == "inactive":
                prefix = "All " if len(counts) == 1 else ""
                self.status_line(f"  {prefix}{count} job{suffix} confirmed inactive ({backend_state.name.lower()})")
            elif state == "requested":
                self.status_line(f"  {count} cancellation request{suffix} accepted; jobs may still be stopping")
            elif state == "preview":
                self.status_line(f"  Would send {count} cancellation request{suffix}; no requests sent")
            elif state == "unconfirmed":
                self.status_line(f"  {count} request outcome{suffix} unconfirmed")
            elif state == "unresolved":
                self.status_line(f"  {count} unresolved job identit{'ies' if count != 1 else 'y'}; no request")
            elif state == "failed":
                self.status_line(f"  {count} failed cancellation request{suffix}")
            else:
                description = CANCELLATION_DESCRIPTIONS[state]
                self.status_line(f"  {count} job{suffix}: {description[0].lower() + description[1:]}")

    def _cancellation_detail(self, name, item):
        if item.state == "inactive":
            description = f"Confirmed inactive ({item.observation.backend_state.name.lower()})"
        elif item.state == "unresolved":
            description = f"Unresolved job identity: {item.reason}; no request"
            if item.recorded_cancellation:
                description += ". " + CANCELLATION_DESCRIPTIONS["recorded_cancellation"]
        elif item.state == "failed":
            description = f"Cancellation request failed: {item.reason}"
        else:
            description = CANCELLATION_DESCRIPTIONS[item.state]
        if item.state in ("preview", "requested") and item.diagnostic:
            description += "; live state unavailable"
        self.status_line(f"  {public_job_name(name, item.local)}: {description}")
        if item.observation is not None:
            missing = "not submitted" if item.state == "not_admitted" else "unavailable"
            self.status_line(f"    Submission: {item.observation.submission or missing}")
            if item.observation.job_id is not None:
                self.status_line(f"    Backend job: {item.observation.job_id}")
            recorded_id = item.recorded_cancellation_job_id
            if recorded_id is not None and recorded_id != item.observation.job_id:
                self.status_line(f"    Backend job: {recorded_id} (at recorded cancellation)")

    def submissions(self, outcomes, *, interrupted=False, details=False):
        outcomes = list(outcomes)
        confirmed = [outcome for outcome in outcomes if outcome.confirmed]
        jobs, tasks = len(confirmed), len({outcome.task for outcome in confirmed})
        if interrupted:
            self._interrupted_submissions(outcomes, jobs, tasks)
        elif confirmed:
            summary = Text.assemble('Submitted ', (str(jobs), 'bold'),
                                    f" job{'s' if jobs != 1 else ''} across ", (str(tasks), 'bold'),
                                    f" Task{'s' if tasks != 1 else ''}.")
            if self.plain:
                self.line(summary.plain)
            else:
                self.console.print(Text.assemble(('✓', 'green'), ' ', summary))
        else:
            self.line("No new jobs were submitted.")
        self._submission_details(outcomes, confirmed, interrupted, details)

    def _interrupted_submissions(self, outcomes, jobs, tasks):
        unknown = sum(outcome.entered and not outcome.confirmed for outcome in outcomes)
        unattempted = sum(not outcome.entered for outcome in outcomes)
        self.line("Submission interrupted", style="bold yellow")
        self.status_line(f"  {jobs} job{'s' if jobs != 1 else ''} confirmed submitted "
                         f"across {tasks} Task{'s' if tasks != 1 else ''}")
        self.status_line(f"  {unknown} submission acceptance{'s' if unknown != 1 else ''} unconfirmed")
        self.status_line(f"  {unattempted} planned job{'s' if unattempted != 1 else ''} not attempted")
        self.status_line("Already submitted jobs may continue; submission was not rolled back.")

    def _submission_details(self, outcomes, confirmed, interrupted, details):
        receipts = outcomes if details else [outcome for outcome in outcomes
                                            if outcome.failed or outcome.entered and not outcome.confirmed]
        if interrupted and not receipts:
            receipts = confirmed
        if receipts:
            self.line("Submission outcomes:" if details else "Submissions requiring attention:")
            for outcome in receipts:
                self.line(f"  {public_job_name(outcome.task, outcome.local)}: {_submission_state(outcome)}")
                if outcome.attempt:
                    self.line("    Attempt: " + outcome.attempt)
                if outcome.submission:
                    self.line("    Submission: " + outcome.submission)
                if outcome.job_id is not None:
                    self.line(f"    Backend job: {outcome.job_id}")


def _submission_state(outcome):
    state = ("confirmed submitted" if outcome.confirmed else
             "acceptance unconfirmed" if outcome.entered else "not attempted")
    if outcome.failed and outcome.confirmed:
        state += "; later submission step failed"
    elif outcome.failed and not outcome.entered:
        state += "; pre-admission failed"
    return state
