"""Scheduled checked execution and complete-result transfer for managed Tasks."""

import os
import subprocess
import sys

from gwf.exceptions import WorkflowError

from gwflow.attempts import submission_records
from gwflow.attempts.store import Store
from gwflow.authoring.dependency_graph import target_dependencies
from gwflow.authoring.shell_templates import Command
from gwflow.execution import apptainer
from gwflow.execution.install_results import finish
from gwflow.execution.staging import prepare_descriptors, stage
from gwflow.inputs.staging_layout import reference_key
from gwflow.storage import owned_files


def execute(store, attempt, local):
    store.validate_roots(required=("work",))
    store.check_inputs(attempt)
    store.require_current_execution(attempt, local)
    for dependency in target_dependencies(attempt["structure"], local):
        store.checked_target(attempt, dependency)
    home = store.execution_dir(attempt, local)
    staging, temporary = home / "staging", home / "tmp"
    if owned_files.exists(home):
        raise WorkflowError("Target execution storage already exists; unchecked work cannot be adopted")
    owned_files.mkdir(staging)
    owned_files.mkdir(temporary)
    baseline = store.input_baseline(attempt)["inputs"]
    target = attempt["structure"]["targets"][local]
    descriptors, member_directories = prepare_descriptors(
        target, attempt["structure"].get("logical_inputs", {}), baseline, home / "descriptors")

    def source_path(reference):
        if isinstance(reference, str):
            return baseline[reference]["resolved"]
        if "logical_input" in reference:
            return descriptors[reference["logical_input"]]
        if "task" in reference:
            return store.retained_path(attempt, reference)
        return store.execution_dir(attempt, reference["target"]) / "committed" / reference["file"]

    staged_inputs, source_directories = stage(
        target.get("staged", {}), staging, source_path,
    )

    def command_path(reference):
        logical = reference.get("external", reference)
        if path := staged_inputs.get(reference_key(logical)):
            return path
        if isinstance(logical, str):
            return logical
        if logical.get("target") == local:
            return staging / logical["file"]
        return source_path(logical)
    execution = store.execution(attempt, local)
    declaration = execution["command"]
    if "literal" in declaration:
        command = declaration["literal"]
    else:
        command = Command(declaration["template"], declaration["bindings"]).render(command_path)
    environment = os.environ.copy()
    if attempt["managed_tmpdir"]:
        environment["TMPDIR"] = str(temporary)
    image = target["image"]
    context = f"Task {attempt['task']} target {local}"
    arguments = ["/bin/bash", "-e", "-c", command]
    if image is not None:
        image = baseline[image]["resolved"]
        context += f" image {image}"
        print(context, file=sys.stderr, flush=True)
        arguments = apptainer.invocation(image, staging, temporary if attempt["managed_tmpdir"] else None,
                                      environment, command, source_directories | member_directories)
    try:
        result = subprocess.run(arguments, cwd=staging, env=environment)
    except OSError as error:
        raise WorkflowError(f"{context} launch failed: {error}") from error
    if result.returncode:
        raise WorkflowError(f"{context} command failed with exit {result.returncode}")
    store.validate_roots()
    paths = target["outputs"]
    observed = owned_files.metadata(staging, paths, sync=True)
    if descriptors:
        store.check_inputs(attempt)
    store.require_current_execution(attempt, local)
    owned_files.commit_directory(staging, home / "committed")
    store.publish(attempt, f"executions/{attempt['executions'][local]}/success.json", "target-success", target=local,
                  execution=attempt["executions"][local], outputs=observed, dependencies=execution["dependencies"])


def main():
    owner_path, task, attempt_id, operation, token, *args = sys.argv[1:]
    store = Store.for_job(owner_path)
    with store.preserve_roots():
        _run_job(store, task, attempt_id, operation, token, args)


def _run_job(store, task, attempt_id, operation, token, args):
    # Locate the selected record using the already recorded results location.
    current = owned_files.read_json(store._task_dir(task) / "current.json")
    if current is None or current.get("attempt") != attempt_id:
        raise WorkflowError("Scheduled job does not own the current Task attempt")
    attempt = store.read(current, "attempt.json", "attempt")
    if attempt is None or store.read(attempt, "ready.json", "ready") is None:
        raise WorkflowError("Task initialization is incomplete")
    attempt = store.current(task, attempt["result_dir"])
    local = args[0] if operation == "execute" else "gwflow_prepare" if operation == "prepare" else "gwflow_complete"
    intent = submission_records.read_intent(store, attempt, local)
    if intent is None or intent["admission"] != token:
        raise WorkflowError("Scheduled job does not own the selected submission generation")
    store.runtime_admission = token
    submission_records.require_dependencies(store, attempt, intent)
    try:
        if operation == "execute":
            execute(store, attempt, local)
        elif operation == "prepare":
            store.prepare(attempt)
        elif operation == "finish":
            if not store.completed(attempt):
                finish(store, attempt)
        else:
            raise WorkflowError("Unknown managed job operation")
    except BaseException:
        store.publish(attempt, f"admissions/{token}/outcome.json", "job-outcome", **submission_records.identity(intent), state="failed")
        raise
    if operation == "finish":
        # Compaction publishes success atomically with the final storage state,
        # and preserves its own failure diagnostic if publication fails.
        store.compact(attempt, intent)
    else:
        store.publish(attempt, f"admissions/{token}/outcome.json", "job-outcome", **submission_records.identity(intent), state="complete")


if __name__ == "__main__":
    try:
        main()
    except WorkflowError as error:
        print(f"gwflow: {error}", file=sys.stderr)
        raise SystemExit(1)
