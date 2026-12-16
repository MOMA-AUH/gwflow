"""Exact Submission observations and controller-filtered Slurm cancellation.

Keep the pinned gwf submission/log contract; numeric-only state caches are never
evidence. Scheduler snapshots are shared by every admission in an observation.
"""

import os
import re
from copy import copy

from gwf.backends import BackendStatus
from gwf.backends.exceptions import BackendError
from gwf.backends.slurm import (
    OPTION_FLAGS, SLURM_JOB_STATES, SLURM_LONG_STATES, SUBMISSION_ARGS_OPTION, TARGET_DEFAULTS, SlurmOps,
)
from gwf.backends.utils import call
from gwf.executors import render_exec_script
from gwf.log_storage import get_log_paths

from .backends import ManagedTrackingBackend
from gwflow.inspection.errors import InspectionBlocker


class SlurmIdentityUnresolved(InspectionBlocker):
    def __init__(self, detail):
        super().__init__("submission_unresolved", "Slurm Submission identity unresolved: " + detail +
                         ". No inactivity is established; inspect the exact Submission and "
                         "establish whole-Task inactivity before using gwflow recover.")


class SlurmSubmissionAbsent(SlurmIdentityUnresolved):
    """A successful snapshot contains neither this Submission nor an ambiguous row."""


class SlurmAccountingUnavailable(BackendError):
    """Accounting failed after a successful live queue snapshot."""


def is_slurm_job_id(value):
    return isinstance(value, str) and re.fullmatch(r"[1-9][0-9]*", value) is not None


def _slurm_log_pattern(path):
    value = os.fspath(path)
    if "\n" in value:
        raise BackendError("Slurm log destinations must fit on one line")
    # sbatch receives one argv element per option, then expands filename patterns.
    return value.replace("%", "%%")


class ManagedSlurmOps(SlurmOps):
    def __init__(self, working_dir, log_mode="full", accounting_enabled=True):
        super().__init__(working_dir, log_mode, accounting_enabled, TARGET_DEFAULTS)
        self.tracked_ids = set()
        self.queried_ids = set()
        self.accounting = {}
        self.queue = None
        self.installation_queue = None
        self.queued_states = {}
        self.active_queue_names = set()
        self.unfinished_queue_names = set()
        self.query_error = None
        self.cancel_capable = False
        self.verified = {}

    def submit_target(self, target, dependencies):
        # Final command options take precedence over slurm_args and SBATCH_*.
        submission = copy(target)
        args = [*target.options.get(SUBMISSION_ARGS_OPTION, ()), f"--job-name={target.name}"]
        if self.log_mode in ("full", "merged"):
            stdout, stderr = get_log_paths(self.working_dir, target.name)
            if self.log_mode == "merged":
                stderr = stdout
            args.extend((f"--output={_slurm_log_pattern(stdout)}", f"--error={_slurm_log_pattern(stderr)}"))
        elif self.log_mode == "none":
            args.extend(("--output=/dev/null", "--error=/dev/null"))
        submission.options = {**target.options, SUBMISSION_ARGS_OPTION: args}
        return super().submit_target(submission, dependencies)

    def compile_script(self, target):
        with render_exec_script(target) as script:
            for name, value in target.options.items():
                if name != SUBMISSION_ARGS_OPTION:
                    print(f"#SBATCH {OPTION_FLAGS[name]}{value}", file=script)
        return script.getvalue()

    def get_job_states(self, tracked_jobs):
        # TrackingBackend eagerly loads states without knowing Submission names.
        # Defer querying until admission supplies both parts of the identity.
        self.tracked_ids.update(tracked_jobs)
        return {}

    def _records(self, output, *, live=False):
        records: dict[str, set[tuple[str, BackendStatus]]] = {}
        for line in output.splitlines():
            if not line.strip():
                continue
            fields = line.split("|")
            if not is_slurm_job_id(fields[0]):
                # squeue also lists other users' arrays and heterogeneous jobs.
                # Its array expressions can be truncated before the closing
                # bracket by Slurm's display limit (SLURM_BITSTR_LEN).
                # Ignore only recognizable out-of-scope IDs. A malformed live
                # identity must not disappear behind terminal accounting.
                if re.fullmatch(r"[1-9][0-9]*(?:_(?:[0-9]+|\[[0-9,:%-]+\]?)|\+[0-9]+)?"
                                r"(?:\.(?:[0-9]+|batch|extern))?", fields[0]):
                    continue
                self.query_error = BackendError("Malformed Slurm job identity in scheduler response")
                continue
            if live and self.installation_queue is not None:
                rows = self.installation_queue.setdefault(fields[0], set())
                if len(fields) == 4:
                    rows.add(tuple(fields[1:]))
                    fields = fields[:3]
                else:
                    rows.add(("", "", ""))
            if len(fields) != 3:
                records.setdefault(fields[0], set()).add(("", BackendStatus.UNKNOWN))
                continue
            job_id, state, name = fields
            words = state.split()
            state = words[0] if words else ""
            code = SLURM_LONG_STATES.get(state, state)
            value = (name, SLURM_JOB_STATES[code])
            if live and value[1] == BackendStatus.SUBMITTED:
                self.queued_states.setdefault(job_id, set()).add((name, code))
            records.setdefault(job_id, set()).add(value)
        return records

    def _observation_error(self, allow_missing_accounting):
        if allow_missing_accounting and isinstance(self.query_error, SlurmAccountingUnavailable):
            return None
        return self.query_error

    def prepare_observations(self, job_ids, *, allow_missing_accounting=False):
        self.tracked_ids.update(job_id for job_id in job_ids if is_slurm_job_id(job_id))
        if self._observation_error(allow_missing_accounting) is not None:
            return
        try:
            if self.queue is None:
                # Operator display preferences must not narrow the activity snapshot.
                environment = {key: value for key, value in os.environ.items()
                               if not key.startswith("SQUEUE_") and key != "SLURM_CLUSTERS"}
                fields = "%i|%t|%j|%E" if self.installation_queue is not None else "%i|%t|%j"
                self.queue = self._records(call("squeue", "--noheader", "--format=" + fields, "--all", "--local",
                                                environ=environment), live=True)
                for records in self.queue.values():
                    for name, state in records:
                        if state in (BackendStatus.SUBMITTED, BackendStatus.RUNNING):
                            self.active_queue_names.add(name)
                        # Unknown live states block removal; only positive
                        # activity can veto an operator's recovery assertion.
                        if not state.is_final():
                            self.unfinished_queue_names.add(name)
                if self.query_error is not None:
                    return
            missing = sorted(self.tracked_ids - self.queried_ids)
            for start in range(0, len(missing), 1024):
                batch = missing[start:start + 1024]
                if self.accounting_enabled:
                    try:
                        output = call("sacct", "--noheader", "--parsable2", "--format=JobIDRaw,State,JobName%1024",
                                      "--allocations", "--local", "--jobs", ",".join(batch))
                    except (BackendError, OSError) as error:
                        self.query_error = SlurmAccountingUnavailable(str(error))
                    else:
                        self.accounting.update(self._records(output))
                self.queried_ids.update(batch)
                if self._observation_error(allow_missing_accounting) is not None:
                    return
        except (BackendError, OSError) as error:
            self.query_error = error

    def pending_before_execution(self, job_id, submission):
        # The gwf status also covers Slurm staging out and resizing.
        return self.queued_states.get(job_id) == {(submission, "PD")}

    def queued_behind(self, completion_id, completion):
        """Find pending jobs whose live mandatory afterok chain reaches this installer."""
        queue = self.installation_queue or {}
        installer = queue.get(completion_id, set())
        if len(installer) != 1 or next(iter(installer))[:2] != ("R", completion):
            return {}
        dependants = {}
        for job_id, rows in queue.items():
            if len(rows) != 1:
                continue
            state, name, dependencies = next(iter(rows))
            if state != "PD" or "?" in dependencies:
                continue
            for clause in dependencies.split(","):
                kind, *jobs = clause.split(":")
                if kind == "afterok":
                    for job in jobs:
                        upstream = job.removesuffix("(unfulfilled)")
                        if is_slurm_job_id(upstream):
                            dependants.setdefault(upstream, []).append((job_id, name))
        waiting, remaining = {}, [completion_id]
        while remaining:
            for job_id, name in dependants.pop(remaining.pop(), ()):
                if job_id not in waiting:
                    waiting[job_id] = name
                    remaining.append(job_id)
        return waiting

    def observe_submission(self, job_id, *, submission, allow_missing_accounting=False):
        key = (job_id, submission, allow_missing_accounting)
        if key in self.verified:
            return self.verified[key]
        if not is_slurm_job_id(job_id):
            raise SlurmIdentityUnresolved("no supported numeric job ID")
        self.prepare_observations([job_id], allow_missing_accounting=allow_missing_accounting)
        if self._observation_error(allow_missing_accounting) is not None:
            # A failed query is not a successful snapshot with missing identity.
            # Keep frontend refresh/wait error handling and its last good result.
            raise BackendError(f"Slurm Submission identity unavailable: {self.query_error}. No inactivity is established.")
        queue = (self.queue or {}).get(job_id, set())
        accounting = self.accounting.get(job_id, set())
        records = queue | accounting
        if not records or any(name != submission for name, state in records):
            error = SlurmIdentityUnresolved
            if (self.query_error is None and submission not in self.unfinished_queue_names
                    and all(name and name != submission for name, state in records)):
                error = SlurmSubmissionAbsent
            raise error(f"job {job_id} is absent or belongs to another Submission")
        # Live state supersedes accounting lag, but never a contradictory name.
        selected = queue or accounting
        if len(selected) != 1:
            raise SlurmIdentityUnresolved(f"conflicting scheduler records for job {job_id}")
        _, state = next(iter(selected))
        if state == BackendStatus.UNKNOWN:
            raise SlurmIdentityUnresolved(f"incomplete scheduler state for job {job_id}")
        self.verified[key] = state
        return state

    def require_cancellation_identity(self, job_id, submission):
        self.observe_submission(job_id, submission=submission)
        if not self.cancel_capable:
            version = call("scancel", "--version").strip()
            match = re.fullmatch(r"slurm (\d+)\.(\d+)\.\d+(?:[-+].*)?", version)
            if match is None or tuple(map(int, match.groups())) < (24, 11):
                raise BackendError("Safe Slurm cancellation requires scancel 24.11 or newer and a controller "
                                   "supporting filtered kill_jobs requests; update the deployment. No request sent.")
            self.cancel_capable = True

    def cancel_submission(self, job_id, submission):
        self.require_cancellation_identity(job_id, submission)
        # Prevent ambient SCANCEL_* options from switching to client filtering,
        # selecting another cluster, or changing the signal/selection semantics.
        environment = {key: value for key, value in os.environ.items()
                       if not key.startswith("SCANCEL_") and key != "SLURM_CLUSTERS"}
        call("scancel", "--verbose", "--ctld", f"--name={submission}", str(job_id), environ=environment)


class ManagedSlurmBackend(ManagedTrackingBackend):
    def _read_status_cache(self):
        return {}  # Upstream's numeric-ID terminal cache cannot establish identity.

    def status(self, target):
        return self.ops.observe_submission(self.get_tracked_id(target), submission=target.name)

    def cancel(self, target):
        self.ops.cancel_submission(self.get_tracked_id(target), target.name)


def create_slurm_backend(working_dir, config):
    return ManagedSlurmBackend(working_dir, name="slurm",
                               ops=ManagedSlurmOps(working_dir, **config.get_namespace("backend.slurm")))
