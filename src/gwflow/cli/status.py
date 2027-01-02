"""Compact managed Task status."""

import os
import shlex
import sys
from fnmatch import fnmatchcase

import click
from gwf.core import pass_context

from gwflow.cli.options import command_hints, output_options
from gwflow.cli.status_errors import StatusCommand
from gwflow.cli.workflow_loading import load_workflow
from gwflow.display.terminal import supports_decoration, supports_keyboard
from gwflow.planning.inspection import plan_workflow
from gwflow.planning.selection import task_selection
from gwflow.reports.static_status import Report
from gwflow.reports.status_json import status_document
from gwflow.reports.task_status import (
    STATES, selected_groups, selected_rows, show_group_targets, status_view, subtree_selection, task_groups,
    task_order, tree_structure,
)
from gwflow.storage.submission_lock import submission_guard


class _StatusChoice(click.Choice):
    def convert(self, value, param, ctx):
        return super().convert("canceled" if value == "cancelled" else value, param, ctx)


def status_selection(workflow, selectors, inspection_command):
    """Explain display labels without adding a group-selector language."""
    names = workflow._tasks
    try:
        return task_selection(names, selectors)
    except click.UsageError as error:
        hints = []
        for group in task_groups(workflow):
            if group.label not in selectors or any(fnmatchcase(name, group.label) for name in names):
                continue
            hints.append(f"{group.label!r} is a group display label; selectors match Task names.")
            hints.append("Member examples: " + ", ".join(group.members[:5]) + (
                f" ({len(group.members) - 5} more)" if len(group.members) > 5 else ""))
            pattern = group.prefix + "__*"
            if {name for name in names if fnmatchcase(name, pattern)} == set(group.members):
                hints.append("Select these Tasks: " + shlex.join(inspection_command("status", pattern, "--static")))
        hints.append("List Task names: " + shlex.join(inspection_command("status", "*", "--static")))
        raise click.UsageError(error.message + "\n" + "\n".join(hints)) from error


@output_options
@click.command(name="status", cls=StatusCommand)
@click.argument("selectors", nargs=-1)
@click.option("-s", "--status", "statuses", multiple=True, type=_StatusChoice(STATES))
@click.option("--tree", is_flag=True, help="Browse the Task hierarchy. Static reports expand all branches.")
@click.option("--grouped", is_flag=True, help="Show the grouped overview within the selection.")
@click.option("--static", "static_report", is_flag=True, help="Print one formatted report; --plain takes precedence.")
@click.option("--json", "json_report", is_flag=True, help="Print one machine-readable JSON status report.")
@pass_context
def status(ctx, selectors, statuses, details, plain, tree, grouped, static_report, json_report):
    """Show Task status for names and quoted globs.

    Workflows with a Composite Task use a tree by default. Ordinary-only
    workflows open in groups, with flat Task rows for explicit selectors.
    Choose at most one override, --tree or --grouped. Neither works with --json.

    Text reports include descendants of selected Composite Tasks and count
    completed computation targets across each subtree. Ancestors
    of selected children provide context only. Task details include
    preparation and completion. JSON selects direct matches only and
    counts each Task's own jobs, including preparation and completion.

    \b
    gwflow status Market            Browse Market and its descendants
    gwflow status Market/Baskets/A  Reveal A under Market and Baskets
    gwflow status Market --grouped  Compare instances across parents
    gwflow status Market --json     Report Market alone

    The terminal browser (minimum 40 x 12) starts trees collapsed except
    for paths to explicit matches or filters. Right and Left explore branches, Space
    toggles one, e expands all and c collapses all. Enter opens Task details
    or toggles a sibling group. Esc goes back. Press p to cycle through
    originating problems, / to search and f to filter states (--status). Clear both
    filters to restore expansion. Use g for groups, r to refresh, ? for help
    and q to quit.

    The tree groups repeated siblings sharing a Task implementation and
    name prefix. Groups show reusable instances and count each target once
    across members' subtrees. Select by Task name.

    Add --details to expand jobs and branches, with preparation before
    children and completion after them. Outside the tree, including with
    --grouped, --details opens flat Task rows with jobs. Static trees expand
    every level. Use --static for one formatted report or --plain for
    undecorated output. Redirected output is plain.
    """
    if json_report and (plain or static_report or tree or grouped):
        raise click.UsageError("--json cannot be combined with --plain, --static, --tree or --grouped.")
    if tree and grouped:
        raise click.UsageError("--tree and --grouped cannot be combined.")
    if (not (json_report or plain or static_report)
            and supports_decoration(sys.stdout) and supports_keyboard(sys.stdin)):
        width, height = os.get_terminal_size(sys.stdout.fileno())
        if width >= 40 and height >= 12:
            from gwflow.browser.app import run_browser
            raise click.exceptions.Exit(run_browser(ctx, selectors, statuses, details, grouped=grouped, tree=tree))
        click.echo("Terminal too small for interactive status (minimum 40 × 12); using plain static output.", err=True)
        plain = True
        click.get_current_context().params["plain"] = True
    inspection_command = command_hints()
    workflow = load_workflow(ctx)
    with submission_guard(ctx.working_dir, workflow.working_dir, waiting_message="Waiting for frontend submission bookkeeping..."):
        names = status_selection(workflow, selectors, inspection_command)
        plan = plan_workflow(workflow, ctx, selectors=names)
        if not json_report:
            names = subtree_selection(plan, names)
        report = Report(plan.store, plain=plain, hints=inspection_command)
        selected = selected_rows(workflow, plan, names=names, hints=inspection_command)
        rows = [row for row in selected if not statuses or row.state in statuses]
        if json_report:
            return status_document(rows, task_order(workflow, plan), details=details)
        total = len(workflow._tasks)
        view = status_view(selectors, has_composites=workflow._has_composites,
                           tree=tree, grouped=grouped, details=details)
        if view == "groups":
            report.overview(selected_groups(workflow, plan, names), selected, total,
                            show_targets=show_group_targets(grouped, (row.in_composition for row in selected)),
                            matching={row.task.name for row in rows} if statuses else None)
            scope = selectors or ("*",)
            command = inspection_command("status", *scope)
            if static_report:
                command.append("--static")
            report.attention(rows, command)
            report.status_line("\nGroups summarize Tasks; selectors match Task names.")
            click.echo("  " + shlex.join(inspection_command("status", *scope, "--static")), color=False)
        else:
            structure = tree_structure(workflow, plan, names) if view == "tree" else None
            report.status(rows, total, expand=details, tree=structure, selected=selected)
        report.workflow_notices(task_order(workflow, plan), rows)
