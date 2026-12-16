"""The dedicated managed-workflow executable, using gwf's backend services."""

import logging
import os
import signal
import sys
import time
from contextlib import ExitStack, nullcontext
from importlib.metadata import entry_points, version
from pathlib import Path

import click
from gwf.backends import guess_backend
from gwf.conf import FileConfig
from gwf.plugins.config import config
from gwf.utils import find_workflow

from gwflow.authoring.managed_context import ManagedContext
from gwflow.cli.cancel import cancel
from gwflow.cli.clean import clean_work
from gwflow.cli.command_group import CommandGroup
from gwflow.cli.logs import logs
from gwflow.cli.recover import recover
from gwflow.cli.run import run
from gwflow.cli.status import status
from gwflow.cli.wait import wait
from gwflow.cli.workers import workers
from gwflow.display.activity import DiagnosticHandler
from gwflow.display.diagnostics import diagnostics_on_stderr


@click.group(cls=CommandGroup)
@click.version_option(version=version("gwflow"), prog_name="gwflow")
@click.option("-f", "--file", default="workflow.py:gwf", help="Workflow file and optional :OBJECT to load.")
@click.option("-b", "--backend", type=click.Choice(sorted({ep.name for ep in entry_points(group="gwf.backends")})),
              help="Backend used to run workflow.")
@click.option("-v", "--verbose", type=click.Choice(("warning", "debug", "info", "error")), default="info")
@click.pass_context
def main(ctx, file, backend, verbose, resolved_workflow=None):
    """Run and inspect managed Tasks. Use COMMAND --help for command options.

    NO_COLOR disables static colors while retaining layout and bars. --verbose
    controls diagnostic logging; --details controls command report depth.
    """
    if ctx.invoked_subcommand == 'wait':
        # Its disposable inspection owns configuration and backend loading too,
        # so even blocked command startup remains interruptible by the parent.
        ctx.meta['wait_started'] = time.monotonic()
        return
    separate_diagnostics = ctx.meta.get("json_status") or ctx.meta.get("nonpaged_logs")
    if separate_diagnostics and isinstance(ctx.obj, ExitStack):
        # After Click emits the output, workflow and plugin exit handlers
        # (and any children they start) must still write diagnostics to stderr.
        ctx.obj.callback(os.dup2, 2, 1)
        ctx.obj.callback(sys.stdout.flush)
    with diagnostics_on_stderr() if separate_diagnostics else nullcontext():
        configure_context(ctx, file, backend, verbose, resolved_workflow)


def configure_context(ctx, file, backend, verbose, resolved_workflow):
    # Importing gwf.cli executes backend and command plugins. Waiting owns that
    # work in its inspection child, including any descendants the imports start.
    from gwf.cli import LOGGING_FORMATS, get_level

    logging.basicConfig(level=get_level(verbose), format=LOGGING_FORMATS[verbose], handlers=[DiagnosticHandler()])
    if resolved_workflow is None:
        try:
            path, obj_name = find_workflow(file)
        except FileNotFoundError:
            filename, _, obj_name = file.partition(":")
            path, obj_name = Path(filename).absolute(), obj_name or "gwf"
    else:
        path, obj_name = resolved_workflow
    working_dir = path.parent.resolve() if path.is_file() else Path.cwd()
    settings = FileConfig.load(working_dir / ".gwfconf.json")
    # Keep explicit settings writable and leave ordinary gwf's defaults alone.
    settings.data.maps.insert(1, {"use_spec_hashes": True})
    if os.getenv("NO_COLOR"):
        ctx.color = False
    backend = backend or settings.get("backend") or guess_backend()[1]
    ctx.obj = ManagedContext(working_dir=str(working_dir), config=settings, backend=backend,
                             workflow_file=path, workflow_obj=obj_name)


for command in (run, status, logs, cancel, recover, clean_work, config, workers, wait):
    main.add_command(command)


def console_main():
    with ExitStack() as shutdown:
        main(obj=shutdown)


def inspection_main(capture):
    """Run a disposable inspection with either discovery or an already selected workflow."""
    def interrupted(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    click.option("--resolved-workflow", type=(click.Path(path_type=Path), str))(main)
    main.add_command(capture)
    main()
