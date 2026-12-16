"""Capture explicit CLI options for inspection hints."""

import click

from gwflow.reports.command_hints import CommandHints


def option_requested(args, name):
    options = args[:args.index("--")] if "--" in args else args
    return any(argument.partition("=")[0] == name for argument in options)


def command_hints():
    """Build an executable inspection hint in the current CLI context."""
    context = click.get_current_context()
    root = context.find_root()
    command = ["gwflow"]
    for name, option in (("file", "--file"), ("backend", "--backend"), ("verbose", "--verbose")):
        if root.get_parameter_source(name) == click.core.ParameterSource.COMMANDLINE:
            command.extend((option, str(root.params[name])))
    return CommandHints(tuple(command), context.params.get("plain", False), context.params.get("selectors", ()))


def output_options(command):
    for name, help_text in (
        ("details", "Expand whole Tasks with lifecycle jobs and diagnostics."),
        ("plain", "Use undecorated output."),
    ):
        if not isinstance(command, click.Command) or not any(parameter.name == name for parameter in command.params):
            command = click.option("--" + name.replace("_", "-"), is_flag=True, help=help_text)(command)
    return command
