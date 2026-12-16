"""Route command diagnostics according to the requested output mode."""

import click

from gwflow.cli.options import option_requested
from gwflow.cli.status_errors import emit_error
from gwflow.display.diagnostics import error_message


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
                emit_error(error)
            if isinstance(error, click.ClickException):
                raise
            raise click.ClickException(error_message(error, ctx.invoked_subcommand or "command")) from error
