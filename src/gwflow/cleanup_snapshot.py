"""Re-evaluate author declarations in a disposable process during cleanup."""

import json
from pathlib import Path

import click
from gwf.core import pass_context

from gwflow.attempts.store import Store
from gwflow.attempts.validation import definition_fingerprint
from gwflow.cli.workflow_loading import load_workflow
from gwflow.planning.execution_scope import validated_declarations


@click.command(name="clean-snapshot")
@click.option("--snapshot-file", "destination", type=click.Path(path_type=Path), required=True)
@pass_context
def capture(ctx, destination):
    # The deleting frontend holds the submission guard. Only reload the
    # declarations here, without acquiring images, locks for submission or jobs.
    workflow = load_workflow(ctx, cache_parent=destination.parent)
    store = Store.for_workflow(workflow)
    # The guarded frontend already checked recorded ownership. It requires
    # these fresh destinations to match that validated set exactly.
    declared, _ = validated_declarations(workflow, store, attempts=())
    destination.write_text(json.dumps({
        "owner": store.owner,
        "destinations": workflow._result_dirs,
        "definitions": {name: definition_fingerprint(structure, commands, True)
                        for name, (structure, commands) in declared.items()},
    }))


if __name__ == "__main__":
    from gwflow.cli import inspection_main

    inspection_main(capture)
