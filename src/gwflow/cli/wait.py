"""Wait for existing attempts without advancing their work."""

import math
import time

import click

from gwflow.planning.wait_outcome import wait_outcome
from gwflow.reports.wait_report import WaitReport
from gwflow.supervision.inspection_client import InspectionProcess


class _WaitTimeout(Exception):
    """The command's overall waiting limit expired."""


@click.command(name='wait')
@click.argument('selectors', nargs=-1)
@click.option('--interval', type=click.FloatRange(min=0, min_open=True), default=60, show_default=True,
              help='Seconds between inspections.')
@click.option('--timeout', type=click.FloatRange(min=0, min_open=True), metavar='SECONDS',
              help='Limit the whole command, including loading, lock waits, and inspections. No limit by default.')
@click.pass_context
def wait(ctx, selectors, interval, timeout):
    """Observe existing Tasks selected by exact names or quoted patterns.

    Include descendants of selected composites and required upstream Tasks.
    Keep the initial Task attempts fixed. Submit, retry, and cancel no work.
    Inspect immediately, then pause between checks. Messages use stderr;
    stdout stays empty. Exit 0 on completion, 1 on failure or required action,
    2 on invalid usage, 124 on timeout, or 130 on Ctrl+C. A timeout does not
    establish Task failure. Jobs can continue after waiting stops.
    """
    if not math.isfinite(interval):
        raise click.BadParameter('must be a finite number greater than zero', param_hint='--interval')
    if timeout is not None and not math.isfinite(timeout):
        raise click.BadParameter('must be a finite number greater than zero', param_hint='--timeout')
    root = ctx.find_root()
    deadline = root.meta['wait_started'] + timeout if timeout is not None else None

    options = ['--file', root.params['file']]
    if root.params['backend'] is not None:
        options.extend(('--backend', root.params['backend']))
    verbosity = []
    if root.get_parameter_source('verbose') == click.core.ParameterSource.COMMANDLINE:
        verbosity = ['--verbose', root.params['verbose']]
    options.extend(verbosity)
    report = WaitReport()
    report.message('Waiting for existing Task attempts.')
    with report.live():
        try:
            _poll(report, options, selectors, verbosity, deadline, interval)
        except (KeyboardInterrupt, _WaitTimeout) as error:
            message = 'Waiting interrupted.' if isinstance(error, KeyboardInterrupt) else f'Waiting timed out after {timeout:g} seconds.'
            report.message(message + ' Submitted jobs may still be queued or running.')
            raise click.exceptions.Exit(130 if isinstance(error, KeyboardInterrupt) else 124)


def _inspect(report, options, selectors, awaited, deadline):
    """Stop only the disposable inspection when the parent is interrupted."""
    inspection = InspectionProcess((options, selectors), module='gwflow.wait_snapshot',
                                   command='wait-snapshot', request=awaited)
    phase = inspection.result.with_suffix('.phase')
    try:
        while not inspection.completed():
            if phase.exists() and not report.tasks:
                report.phase = phase.read_text()
            _pause(deadline, 0.025)
        _pause(deadline, 0)
        snapshot, failure, output = inspection.outcome()
        return snapshot, failure, output, inspection.process.returncode
    except (KeyboardInterrupt, _WaitTimeout):
        inspection.stop()
        if phase.exists():
            report.message(phase.read_text())
        output, diagnostics = inspection.output()
        if output or diagnostics:
            report.message(output + diagnostics, nl=False)
        raise
    finally:
        inspection.close()


def _poll(report, options, selectors, verbosity, deadline, interval):
    awaited = None
    previous_output = None
    while True:
        _pause(deadline, 0)
        snapshot, failure, output, returncode = _inspect(report, options, selectors, awaited, deadline)
        captured = output + (snapshot['inspection_diagnostics'] if snapshot is not None else '')
        if captured and captured != previous_output:
            report.message(captured, nl=False)
        previous_output = captured
        _pause(deadline, 0)
        if failure:
            report.message(failure)
            report.message('Waiting failed. Submitted jobs may still be queued or running.')
            raise click.exceptions.Exit(returncode if returncode == 2 else 1)
        report.scheduler_status(snapshot['scheduler_errors'])
        if awaited is None:
            options = snapshot['inspection_options'] + verbosity
            awaited = {task['name']: task['attempt'] for task in snapshot['tasks']}
            selectors = tuple(awaited)
        report.update(snapshot['tasks'])
        _pause(deadline, 0)
        outcome = wait_outcome(snapshot)
        if outcome == 'complete':
            report.phase = 'All awaited Task attempts are complete.'
            if not report.decorated:
                report.message(report.phase)
            return
        if outcome == 'action_required':
            report.message('Waiting cannot complete; another command is required. Submitted jobs may still be queued or running.')
            raise click.exceptions.Exit(1)
        _pause(deadline, interval)


def _pause(deadline, seconds):
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise _WaitTimeout
        seconds = min(seconds, remaining)
    time.sleep(seconds)
    if deadline is not None and time.monotonic() >= deadline:
        raise _WaitTimeout
