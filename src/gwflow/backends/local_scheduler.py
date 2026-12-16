"""gwf 3 scheduling with streaming logs and attested descendant termination.

Only this adapter depends on upstream's private scheduler hooks. Resource and
dependency scheduling stay upstream; execution and terminal evidence stay here.
"""

import asyncio
import logging
import os
import signal
import socket
import sys
import tempfile
from contextlib import ExitStack

from gwf.backends.exceptions import BackendError
from gwf.backends.local import LocalStatus, Scheduler, Server, get_socket_path
from gwf.log_storage import get_log_paths, prepare_log_storage_for_target

from gwflow.backends.termination_ledger import TerminationRecords
from gwflow.supervision import local_job

logger = logging.getLogger(__name__)


class _JobNotStarted(Exception):
    """The launch failed and no supervisor can have started computation."""


async def _launch_supervisor(control, stdin, script, **options):
    try:
        with stdin:
            return await asyncio.create_subprocess_exec(
                sys.executable, "-m", "gwflow.supervision.local_job", script,
                stdin=stdin, start_new_session=True, **options,
            )
    except OSError as error:
        # asyncio can fail after exec. A live peer can still start the job,
        # and a peer that already started it leaves its byte even after exit.
        try:
            marker = control.recv(1, socket.MSG_DONTWAIT)
        except BlockingIOError:
            marker = None
        if marker == b"":
            raise _JobNotStarted from error
        raise


class ManagedScheduler(Scheduler):
    def __init__(self, working_dir, max_cores, max_memory):
        super().__init__(working_dir, max_cores, max_memory)
        self.started = set()
        self.records = TerminationRecords(self.working_dir)
        self.records.resume()

    def enqueue_task(self, name, script, working_dir, time_limit, deps, cores=1, memory="1g"):
        # Invalidate old receipts before upstream can schedule the submission.
        self.records.record(name, LocalStatus.UNKNOWN)
        return super().enqueue_task(name, script, working_dir, time_limit, deps, cores, memory)

    async def cancel_task(self, tid):
        if tid not in self.tasks:
            raise BackendError(f"Unknown task {tid}.")
        target = self.tasks[tid]
        state = self.task_states[tid]
        if state == LocalStatus.SUBMITTED:
            target.cancel_requested = True
            self._finish_target(target, LocalStatus.CANCELLED)
            self._schedule()
        elif state == LocalStatus.RUNNING and not target.cancel_requested:
            target.cancel_requested = True
            # Before the coroutine starts, cancellation would bypass its cleanup.
            if tid in self.started:
                target.execution.cancel()
        # A response acknowledges the request; terminal state follows cleanup.

    def _finish_target(self, target, state):
        if target.done.done():
            return
        try:
            self.records.record(target.name, state)
        except Exception:
            logger.exception("Local job %s could not persist termination evidence", target.name)
            state = LocalStatus.UNKNOWN
        super()._finish_target(target, state)

    async def _run_target(self, target):
        self.started.add(target.tid)
        state = await self._execute_task(target)
        target.execution = None
        self._finish_target(target, state)
        # Failed evidence publication is unresolved too: retain its reservation.
        if self.task_states[target.tid] != LocalStatus.UNKNOWN:
            self.available_cores += target.cores
            self.available_memory += target.memory
        self._schedule()

    async def _execute_task(self, target):
        if target.cancel_requested:
            return LocalStatus.CANCELLED
        # Before launch, even a failure closing partially prepared files is final.
        outcome = LocalStatus.FAILED
        try:
            with ExitStack() as setup:
                prepare_log_storage_for_target(self.working_dir, target.name)
                stdout_path, stderr_path = get_log_paths(self.working_dir, target.name)
                stdout = setup.enter_context(stdout_path.open("wb"))
                stderr = setup.enter_context(stderr_path.open("wb"))
                script = setup.enter_context(tempfile.NamedTemporaryFile(mode="w", prefix="gwflow_"))
                script.write(target.script)
                script.flush()
                environment = {**os.environ, "GWF_EXEC_WORKFLOW_ROOT": str(self.working_dir)}
                control, stdin = socket.socketpair()
                setup.enter_context(control)
                setup.enter_context(stdin)
                # Shield spawn so cancellation cannot orphan a just-created process.
                outcome = LocalStatus.UNKNOWN
                launch = asyncio.create_task(_launch_supervisor(
                    control, stdin, script.name, cwd=target.working_dir,
                    env=environment, stdout=stdout, stderr=stderr,
                ))
                try:
                    process = await asyncio.shield(launch)
                    await asyncio.wait_for(process.wait(), timeout=target.time_limit)
                    terminal = LocalStatus.COMPLETED if process.returncode == local_job.COMPLETED else LocalStatus.FAILED
                except (asyncio.CancelledError, TimeoutError) as error:
                    # Later cancellation or shutdown must not interrupt attestation.
                    target.cancel_requested = True
                    process = await launch
                    control.close()
                    await process.wait()
                    terminal = LocalStatus.CANCELLED if isinstance(error, asyncio.CancelledError) else LocalStatus.KILLED
                if process.returncode in local_job.CONFIRMED_TERMINATION:
                    outcome = terminal
        except _JobNotStarted:
            outcome = LocalStatus.FAILED
            logger.exception("Local job %s failed to launch before computation started", target.name)
        except Exception:
            logger.exception("Local job %s encountered an error (outcome %s)", target.name, outcome.name)
        return outcome


class ManagedServer(Server):
    async def send_response(self, writer, kind, **kwargs):
        if kind == "task_states":
            kwargs["gwflow_process_tree"] = 1
            kwargs["gwflow_submissions"] = {tid: target.name for tid, target in self.scheduler.tasks.items()}
            kwargs["gwflow_termination_records"] = 1
        await super().send_response(writer, kind, **kwargs)


async def serve(working_dir, max_cores, max_memory):
    scheduler = ManagedScheduler(working_dir, max_cores, max_memory)
    server = ManagedServer(scheduler)
    serving = asyncio.create_task(server.start_server(get_socket_path(working_dir)))
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signum, serving.cancel)
    await serving
