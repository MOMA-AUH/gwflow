"""Inject exceptional CLI transitions while submitting to real local workers.

The local worker protocol cannot pause a submitting CLI before tracking is
saved, reject one submission, or coordinate its two backend observations.
This fixture uses only gwf's existing backend plugin contract for those cases.
"""

import json
import logging
import os
from pathlib import Path
import shlex
import socket
import sys
import time

from gwf import Target
from gwf.backends import BackendStatus
from gwf.backends.base import TrackingBackend
from gwf.backends.local import Client, LocalStatus, LocalOps, TARGET_DEFAULTS, get_socket_path


def wait_for(predicate, timeout=20):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise RuntimeError("timed out waiting for fixture coordination")
        time.sleep(0.05)


class RecoveryBackend(TrackingBackend):
    active = False

    def __init__(self, working_dir):
        if self.active:
            raise AssertionError("planning backend must close before submitting backend opens")
        self.work = Path(working_dir)
        self.options = json.loads((self.work / "injection.json").read_text())
        if self.options.get("stall_connection"):
            # Model a blackholed worker, not an immediately refused port.
            def stalled_connect(sock, address):
                time.sleep(60)
            socket.socket.connect = stalled_connect
        scheduler_dir = self.work / self.options.get("scheduler_directory", ".")
        super().__init__(working_dir, name="local", ops=LocalOps(scheduler_dir, get_socket_path(scheduler_dir), TARGET_DEFAULTS))
        if self.options.get("identity_directory"):
            self.ops.working_dir = str(self.work / self.options["identity_directory"])
        self.submitted = False
        self.cancelled = False

    @property
    def target_defaults(self):
        if self.options.get("reject_before_admission"):
            raise RuntimeError("injected pre-admission resource rejection")
        if self.options.get("capture_options"):
            return {"cores": 1, "memory": "1g"}
        return super().target_defaults

    def status(self, target):
        if self.options.get("fail_status_prefix") and target.name.startswith(self.options["fail_status_prefix"] + "__"):
            raise RuntimeError("injected backend observation failure")
        if self.options.get("record_status"):
            with (self.work / "backend-observations.jsonl").open("a") as stream:
                stream.write(json.dumps(target.name) + "\n")
        for prefix, state in self.options.get("job_states", {}).items():
            if target.name.startswith(prefix + "__"):
                return BackendStatus[state]
        if self.options.get("queued_prefix") and target.name.startswith(self.options["queued_prefix"] + "__"):
            return BackendStatus.SUBMITTED
        if self.options.get("running_prefix") and target.name.startswith(self.options["running_prefix"] + "__"):
            return BackendStatus.RUNNING
        # A restarted local worker forgets history and uses a new session ID.
        # Compatibility journeys replay observed terminal states for exact old
        # submission names; new submissions still use the real worker.
        if target.name in self.options.get("submission_states", {}):
            return BackendStatus[self.options["submission_states"][target.name]]
        if self.options.get("hold_observation"):
            (self.work / "observation-held").touch()
            wait_for(lambda: (self.work / "observation-release").exists())
        return super().status(target)

    def submit(self, target, dependencies):
        if self.options.get("submission_warnings"):
            logging.warning("Submission warning for %s", target.name.split("__")[1])
            time.sleep(0.4)
        if self.options.get("capture_options"):
            with (self.work / "submitted-options.jsonl").open("a") as stream:
                stream.write(json.dumps({"name": target.name, "options": target.options}) + "\n")
        if target.name == self.options.get("reject") or (self.options.get("reject_prefix") and target.name.startswith(self.options["reject_prefix"] + "__")):
            raise RuntimeError("injected submission failure")
        if target.name == self.options.get("hold_submission") or (self.options.get("hold_submission_prefix") and target.name.startswith(self.options["hold_submission_prefix"] + "__")):
            (self.work / "submission-held").touch()
            wait_for(lambda: (self.work / "submission-release").exists())
        faults = [*self.options.get("job_fault_prefixes", []), self.options.get("job_fault")]
        if any(prefix and target.name.startswith(prefix + "__") for prefix in faults):
            original = shlex.split(target.spec.removeprefix("exec "))
            target.spec = "exec " + shlex.join([sys.executable, str(self.work / "job_fault.py"), str(self.work), *original[1:]])
        if self.options.get("shell_epilogue"):
            # Keep a shell parent even on Bash, as Dash does for one command.
            target.spec += "\n:"
        super().submit(target, dependencies)
        self.submitted = True
        if target.name.startswith(self.options.get("hold_after_acceptance", "\0") + "__"):
            (self.work / "acceptance-held").touch()
            wait_for(lambda: (self.work / "acceptance-release").exists())
        if self.options.get("record_acceptances"):
            with (self.work / "backend-acceptances.jsonl").open("a") as stream:
                stream.write(json.dumps({"name": target.name, "id": super().get_tracked_id(target)}) + "\n")
        if self.options.get("lose_tracking") and target.name.startswith(self.options["lose_tracking"] + "__"):
            os._exit(93)
        if self.options.get("lose_ack") and target.name.startswith(self.options["lose_ack"] + "__"):
            raise RuntimeError("injected lost acknowledgement after acceptance")
        if self.options.get("interrupt_after_acceptance") and target.name.startswith(self.options["interrupt_after_acceptance"] + "__"):
            raise KeyboardInterrupt

    def get_tracked_id(self, target):
        prefix = self.options.get("fail_tracking_prefix")
        if prefix and target.name.startswith(prefix + "__"):
            raise RuntimeError("injected tracking lookup failure")
        tracked = super().get_tracked_id(target)
        prefix = self.options.get("conflicting_tracking_prefix")
        if prefix and target.name.startswith(prefix + "__") and tracked is not None:
            return "different-session:" + tracked
        return tracked

    def cancel(self, target):
        if self.options.get("record_cancellations"):
            with (self.work / "cancellation-requests.jsonl").open("a") as stream:
                stream.write(json.dumps(target.name) + "\n")
        prefix = self.options.get("reject_cancel_prefix")
        if prefix and target.name.startswith(prefix + "__"):
            raise RuntimeError("injected cancellation rejection")
        prefix = self.options.get("interrupt_cancel_prefix")
        if prefix and target.name.startswith(prefix + "__"):
            raise KeyboardInterrupt
        if not self.options.get("accept_cancel_only"):
            super().cancel(target)
        self.cancelled = True

    def __enter__(self):
        type(self).active = True
        return self

    def __exit__(self, *exc):
        try:
            if self.submitted and self.options.get("hold_tracking"):
                (self.work / "tracking-held").touch()
                wait_for(lambda: (self.work / "tracking-release").exists(),
                         timeout=self.options.get("tracking_timeout", 20))
            if self.submitted and self.options.get("fail_tracking_flush"):
                raise RuntimeError("injected backend tracking flush failure")
            if self.cancelled and self.options.get("fail_cancel_flush"):
                raise RuntimeError("injected cancellation tracking flush failure")
            if self.options.get("fail_backend_close"):
                raise RuntimeError("injected backend close failure")
            transition = self.options.get("fail_after_observation")
            if transition and not (self.work / "transition-done").exists():
                # Release an actually running job into failure after planning's
                # snapshot, before the CLI opens its submitting backend.
                target = Target(transition, [], [], {})
                job_id = str(super().get_tracked_id(target))
                (self.work / "old.release").touch()
                def failed():
                    with Client.connect(get_socket_path(self.work)) as client:
                        return client.status()[job_id] == LocalStatus.FAILED
                wait_for(failed)
                (self.work / "fail-after-release").unlink()
                (self.work / "transition-done").touch()
            super().__exit__(*exc)
        finally:
            type(self).active = False


setup = (RecoveryBackend, -1)
