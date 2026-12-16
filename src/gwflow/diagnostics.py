"""Command errors retain useful context and the original unexpected traceback."""

from contextlib import contextmanager, redirect_stdout
import ctypes
import os
import sys
import traceback

import click

from gwflow.display.activity import message


@contextmanager
def diagnostics_on_stderr():
    """Include inherited child-process output in the diagnostic stream."""
    original = sys.stdout
    original.flush()
    saved = os.dup(1)
    try:
        os.dup2(2, 1)
        with redirect_stdout(sys.stderr):
            yield
    finally:
        try:
            sys.stderr.flush()
            original.flush()
            # Native plugins can buffer C stdio independently of Python.
            # Flush it while descriptor 1 still points to stderr.
            ctypes.CDLL(None).fflush(None)
        finally:
            os.dup2(saved, 1)
            os.close(saved)


def error_message(error, summary):
    if isinstance(error, click.ClickException):
        return error.format_message()
    if isinstance(error, SyntaxError):
        return (f"could not load the workflow\n  {error.filename}:{error.lineno}\n"
                f"  {error.msg}\n  Correct this source location and try again.")
    if isinstance(error, OSError):
        return f"{error}\n  Check the affected resource and its permissions."
    return (f"{summary} failed unexpectedly\n  {type(error).__name__}: {error}\n\n"
            "Traceback:\n" + "".join(traceback.format_exception(error)))


def report_error(error, summary):
    """Report a caught failure without changing a command's partial receipts."""
    message("Error: " + error_message(error, summary), err=True)


def option_requested(args, name):
    options = args[:args.index("--")] if "--" in args else args
    return any(argument.partition("=")[0] == name for argument in options)


class CommandGroup(click.Group):
    def resolve_command(self, ctx, args):
        name, command, remaining = super().resolve_command(ctx, args)
        if name == "status":
            ctx.meta["json_status"] = option_requested(remaining, "--json")
        elif name == "logs":
            ctx.meta["nonpaged_logs"] = option_requested(remaining, "--no-pager")
        return name, command, remaining

    def invoke(self, ctx):
        try:
            return super().invoke(ctx)
        except (click.Abort, click.exceptions.Exit):
            raise
        except Exception as error:
            # Configuration and backend selection happen before status gets its
            # command context. Keep those caught loading failures structured too.
            if ctx.meta.get("json_status"):
                from .status_json import emit_error
                emit_error(error)
            if isinstance(error, click.ClickException):
                raise
            raise click.ClickException(error_message(error, ctx.invoked_subcommand or "command")) from error
