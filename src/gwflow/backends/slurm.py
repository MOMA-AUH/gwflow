"""Submit and cancel Slurm jobs with exact submission identities."""

import os
import re
from copy import copy

from gwf.backends.exceptions import BackendError
from gwf.backends.slurm import OPTION_FLAGS, SUBMISSION_ARGS_OPTION
from gwf.backends.utils import call
from gwf.executors import render_exec_script
from gwf.log_storage import get_log_paths

from gwflow.backends.slurm_observations import ObservedSlurmOps, is_slurm_job_id
from gwflow.backends.tracking import ManagedTrackingBackend


def overrides_dependency(options):
    """gwf appends slurm_args after its mandatory afterok option."""
    for arg in options.get(SUBMISSION_ARGS_OPTION) or ():
        if not isinstance(arg, str) or arg.startswith("--dep"):
            return True
        # These common resource options take a value, e.g. -pdebug.
        # Other short options may bundle -d, e.g. -vdafterok:1234.
        if arg.startswith(("--", "-A", "-C", "-p", "-q")):
            continue
        if arg.startswith("-") and "d" in arg:
            return True
    return False


def _slurm_log_pattern(path):
    value = os.fspath(path)
    if "\n" in value:
        raise BackendError("Slurm log destinations must fit on one line")
    # sbatch receives one argv element per option, then expands filename patterns.
    return value.replace("%", "%%")


class ManagedSlurmOps(ObservedSlurmOps):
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
        job_id = super().submit_target(submission, dependencies)
        # A successful command can still leave acceptance uncertain. Never
        # publish an empty ID or splice an arbitrary string into afterok.
        if not is_slurm_job_id(job_id):
            raise BackendError(f"Slurm did not return a supported numeric job ID for {target.name}")
        return job_id

    def compile_script(self, target):
        with render_exec_script(target) as script:
            for name, value in target.options.items():
                if name != SUBMISSION_ARGS_OPTION:
                    print(f"#SBATCH {OPTION_FLAGS[name]}{value}", file=script)
        return script.getvalue()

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
