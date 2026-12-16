"""Keep status errors structured across parsing and command execution."""

import json

import click

from gwflow.cli.options import option_requested
from gwflow.display.diagnostics import diagnostics_on_stderr, error_message


def emit_error(error):
    usage = isinstance(error, click.UsageError)
    message = error_message(error, "status")
    click.echo(json.dumps({"schema_version": 1, "error": {
        "code": "usage_error" if usage else "inspection_failed", "message": message}}))
    click.echo("Error: " + message, err=True)
    raise click.exceptions.Exit(2 if usage else 1)


class StatusCommand(click.Command):
    """Keep status parser errors inside its opt-in JSON error boundary."""

    def make_context(self, info_name, args, parent=None, **extra):
        requested = option_requested(args, "--json")
        try:
            return super().make_context(info_name, args, parent=parent, **extra)
        except click.UsageError as error:
            if not requested:
                raise
            emit_error(error)

    def invoke(self, ctx):
        if not ctx.params.get("json_report"):
            return super().invoke(ctx)
        try:
            with diagnostics_on_stderr():
                document = super().invoke(ctx)
        except (click.Abort, click.exceptions.Exit):
            raise
        except Exception as error:
            emit_error(error)
        click.echo(json.dumps(document))
