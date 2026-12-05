"""Owned storage and persistent evidence for the managed Task lifecycle."""

from contextlib import nullcontext
from copy import deepcopy
from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path
from uuid import uuid4

from gwf.exceptions import WorkflowError
from gwf.utils import is_valid_name

from . import _files, _observations, _records, images, inputs, staging
from ._records import _uuid
from .commands import Command, shell
from .logical_inputs import LogicalInput, valid_selections
from .inspection_errors import InspectionBlocker, ResultOwnershipConflict
from .workflow import RetainedOutput, TargetOutput, relative_path, validate_destinations


def execution_job_name(task, local, generation):
    return f"{task}__{local}__{generation}"


def _overlap(left, right):
    return left == right or left in right.parents or right in left.parents


def _device(path):
    while not path.exists():
        path = path.parent
    return path.stat().st_dev


def _record(kind, **fields):
    return {"kind": "gwflow." + kind, "schema": 1, **fields}


def _matches(record, kind, **identity):
    return (isinstance(record, dict) and record.get("kind") == "gwflow." + kind
            and type(record.get("schema")) is int and record["schema"] == 1
            and all(record.get(key) == value for key, value in identity.items()))


def _valid_metadata(observations, paths):
    return (isinstance(observations, dict) and observations.keys() == set(paths)
            and all(isinstance(value, dict) and type(value.get("size")) is int
                    and value["size"] >= 0 and type(value.get("mtime_ns")) is int
                    for value in observations.values()))


def _fingerprint(structure, commands, tracking):
    definition = {"structure": structure, "commands": commands if tracking else None}
    return hashlib.sha256(json.dumps(definition, sort_keys=True).encode()).hexdigest()


def target_dependencies(structure, local):
    return sorted({reference["target"] for reference in structure["targets"][local]["inputs"]
                   if isinstance(reference, dict) and "target" in reference})


def producer_names(structure):
    return sorted({reference["task"] for reference in structure["inputs"] if isinstance(reference, dict)})


def _boundary_reference(value, store, workflow):
    if isinstance(value, RetainedOutput):
        if (value.workflow is not workflow or value.task_name not in workflow._task_declarations
                or value.name not in workflow._task_declarations[value.task_name].retained):
            raise WorkflowError("Retained input must name a registered output in this Workflow")
        return {"task": value.task_name, "output": value.name}
    return inputs.declared_path(value, store.working_dir)


def ordered_targets(structure):
    return _dependency_order({local: set(target_dependencies(structure, local)) for local in structure["targets"]}, "Task target")


def ordered_tasks(declared):
    return _dependency_order({name: set(producer_names(structure)) for name, (structure, _) in declared.items()}, "Task")


def _dependency_order(remaining, kind):
    ordered = []
    while remaining:
        ready = sorted(local for local, dependencies in remaining.items() if not dependencies)
        if not ready:
            raise WorkflowError(f"{kind} dependency graph contains a cycle")
        ordered.extend(ready)
        for local in ready:
            del remaining[local]
        for dependencies in remaining.values():
            dependencies.difference_update(ready)
    return ordered


def _target_reference(task, reference):
    if (not isinstance(reference, TargetOutput) or reference.target not in task.targets.values()
            or reference.filename not in reference.target.outputs):
        raise WorkflowError("Target reference is not a declared input or output of its owning Task")
    return {"target": reference.target.name, "file": reference.filename}


def _local_input_reference(task, value, store, workflow):
    if isinstance(value, TargetOutput):
        return _target_reference(task, value)
    if isinstance(value, LogicalInput):
        if task._logical_inputs.get(value.name) is not value:
            raise WorkflowError(f"Logical input {value.name!r} must belong to the target's Task")
        return {"logical_input": value.name}
    return _boundary_reference(value, store, workflow)


def declarations(task, store, workflow):
    """Canonical logical structure and commands; generated paths never enter."""
    images.validate_executors(task, workflow)
    boundary = []
    for value in task.inputs:
        reference = _boundary_reference(value, store, workflow)
        if reference not in boundary:
            boundary.append(reference)
    if not task.targets:
        raise WorkflowError("Managed Tasks require at least one target")
    targets = {}
    commands = {}
    for name, target in sorted(task.targets.items()):
        if target.name != name:
            raise WorkflowError("A target's local name cannot change after declaration")
        if not target.outputs:
            raise WorkflowError(f"Task has outputless inner target {name!r}")
        outputs = [relative_path(path) for path in target.outputs]
        validate_destinations(outputs)
        incoming = []
        for value in target.inputs:
            reference = _local_input_reference(task, value, store, workflow)
            if not isinstance(value, (TargetOutput, LogicalInput)) and reference not in boundary:
                raise WorkflowError(f"Target {name!r} uses an undeclared Task boundary input")
            if reference not in incoming:
                incoming.append(reference)
        incoming.sort(key=lambda item: json.dumps(item, sort_keys=True))
        targets[name] = {"inputs": incoming, "outputs": sorted(outputs)}
        targets[name]["image"] = None
        if target.image is not None:
            alias = images.binding(target.image, store.working_dir)
            targets[name]["image"] = alias
            overrides = {path: _local_input_reference(task, value, store, workflow)
                         for path, value in target.stage_as.items()}
            layout = staging.input_layout(incoming, outputs, lambda reference:
                                          workflow._task_declarations[reference["task"]].retained[reference["output"]][1],
                                          overrides)
            if layout:
                targets[name]["staged"] = layout
        if isinstance(target.spec, str):
            commands[name] = {"literal": target.spec}
        elif isinstance(target.spec, Command):
            bindings = {}
            for slot, reference in target.spec.bindings.items():
                if isinstance(reference, (str, os.PathLike, RetainedOutput, LogicalInput)):
                    alias = _local_input_reference(task, reference, store, workflow)
                    if alias not in incoming:
                        raise WorkflowError(f"Command binding {slot!r} is not a declared target input")
                    bindings[slot] = {"external": alias} if isinstance(alias, str) else alias
                    continue
                resolved = _target_reference(task, reference)
                if reference.target is not target and resolved not in incoming:
                    raise WorkflowError(f"Command binding {slot!r} is not a declared input or output of {name!r}")
                bindings[slot] = resolved
            commands[name] = {"template": target.spec.template, "bindings": bindings}
        else:
            raise WorkflowError("A target command must be literal text or shell(template, **bindings)")
    retained = {}
    for name, (source, path) in sorted(task.retained.items()):
        if source.target not in task.targets.values() or source.filename not in source.target.outputs:
            raise WorkflowError(f"Retained output {name!r} has an undeclared source")
        retained[name] = {"target": source.target.name, "source": source.filename, "path": relative_path(path)}
    validate_destinations([item["path"] for item in retained.values()])
    for target in targets.values():
        if target["image"] is not None and target["image"] not in boundary:
            boundary.append(target["image"])
    boundary.sort(key=lambda item: json.dumps(item, sort_keys=True))
    structure = {"inputs": boundary, "targets": targets, "retained": retained}
    if task._logical_inputs:
        structure["logical_inputs"] = {name: value.selection(store.working_dir) for name, value in task._logical_inputs.items()}
    ordered_targets(structure)
    return structure, commands


def valid_command(command, target, local):
    try:
        if "literal" in command:
            return set(command) == {"literal"} and isinstance(command["literal"], str)
        if set(command) != {"template", "bindings"}:
            return False
        shell(command["template"], **command["bindings"])
        for binding in command["bindings"].values():
            if set(binding) == {"external"} and binding["external"] in target["inputs"]:
                continue
            if set(binding) in ({"task", "output"}, {"logical_input"}) and binding in target["inputs"]:
                continue
            if (set(binding) != {"target", "file"} or not
                    ((binding["target"] == local and binding["file"] in target["outputs"]) or binding in target["inputs"])):
                return False
        return True
    except (KeyError, TypeError, ValueError, AttributeError, WorkflowError):
        return False


def _valid_attempt(attempt):
    """Reject incomplete or incompatible records before using any stored paths."""
    try:
        structure, commands = attempt["structure"], attempt["commands"]
        targets, retained = structure["targets"], structure["retained"]
        if (not valid_selections(structure.get("logical_inputs", {}))
                or not isinstance(structure["inputs"], list)
                or any(not (isinstance(path, str) and Path(path).is_absolute()
                            or isinstance(path, dict) and set(path) == {"task", "output"}
                            and isinstance(path["task"], str) and is_valid_name(path["task"])
                            and isinstance(path["output"], str) and path["output"])
                       for path in structure["inputs"])
                or not isinstance(attempt["producers"], dict) or set(attempt["producers"]) != set(producer_names(structure))
                or attempt["task"] in attempt["producers"] or any(not _uuid(value) for value in attempt["producers"].values())
                or not targets
                or set(targets) != set(attempt["executions"]) or set(targets) != set(commands)
                or set(attempt["jobs"]) != set(targets) | {"gwflow_prepare", "gwflow_complete"}
                or not _uuid(attempt["preparation"]) or not _uuid(attempt["operation"]) or type(attempt["command_tracking"]) is not bool
                or "repair_from" in attempt and (not _uuid(attempt["repair_from"]) or attempt["repair_from"] == attempt["operation"])
                or type(attempt["managed_tmpdir"]) is not bool):
            return False
        for local, target in targets.items():
            if (not isinstance(local, str) or not is_valid_name(local) or local.startswith("gwflow_")
                    or not (target["image"] is None or isinstance(target["image"], str) and target["image"] in structure["inputs"])
                    or not _uuid(attempt["executions"][local]) or not isinstance(target["inputs"], list)
                    or any(not (reference in structure["inputs"]
                               or isinstance(reference, dict) and set(reference) == {"logical_input"}
                               and reference["logical_input"] in structure.get("logical_inputs", {})
                               or isinstance(reference, dict) and set(reference) == {"target", "file"}
                               and reference["target"] in targets and reference["file"] in targets[reference["target"]]["outputs"])
                           for reference in target["inputs"])
                    or not isinstance(target["outputs"], list) or not target["outputs"]
                    or any(relative_path(path) != path for path in target["outputs"])
                    or attempt["jobs"][local] != execution_job_name(attempt["task"], local, attempt["executions"][local])):
                return False
            validate_destinations(target["outputs"])
            if not staging.valid_layout(target.get("staged", {}),
                                        target["inputs"] if target["image"] is not None else [], target["outputs"]):
                return False
            if not valid_command(commands[local], target, local):
                return False
        for name, item in retained.items():
            if (not isinstance(name, str) or not name or item["target"] not in targets
                    or item["source"] not in targets[item["target"]]["outputs"]
                    or relative_path(item["path"]) != item["path"]):
                return False
        ordered_targets(structure)
        validate_destinations([item["path"] for item in retained.values()])
        if attempt["jobs"]["gwflow_prepare"] != execution_job_name(attempt["task"], "gwflow_prepare", attempt["preparation"]):
            return False
        if attempt["jobs"]["gwflow_complete"] != execution_job_name(attempt["task"], "gwflow_complete", attempt["operation"]):
            return False
        expected = _fingerprint(structure, commands, attempt["command_tracking"])
        return attempt["fingerprint"] == expected and relative_path(attempt["result_dir"]) == attempt["result_dir"]
    except (KeyError, TypeError, ValueError, AttributeError, WorkflowError):
        return False


@dataclass
class TaskObservation:
    name: str
    action: str
    reason: str
    structure: dict
    commands: dict
    attempt: dict | None = None
    work_present: bool = False
    submissions: dict = field(default_factory=dict)
    superseded_submissions: list = field(default_factory=list)
    replacement_submissions: list = field(default_factory=list)
    pending: list = field(default_factory=list)
    retry: list = field(default_factory=list)
    consumers: dict = field(default_factory=dict)
    removal: dict | None = None
    compare_by_logical_identity: bool = False
    # Presentation facts survive a later submission gate without changing the plan.
    observations_available: bool = False
    restart_required: bool = False
    repeated_jobs: set[str] = field(default_factory=set)
    input_changes: dict = field(default_factory=dict)
    reason_details: list[str] | None = None
    reason_code: str = "no_attempt"


class Store:
    """Own locations, initialize attempts, and validate their durable evidence."""

    def __init__(self, working_dir, *, work_root="work", results_root="results", staging_root=None):
        self.working_dir = Path(working_dir).resolve()
        def resolve(value):
            path = Path(value)
            return (path if path.is_absolute() else self.working_dir / path).resolve()
        book = resolve(".gwf")
        self.locations = {"book": book, "work": resolve(work_root), "results": resolve(results_root),
                          "staging": resolve(staging_root) if staging_root is not None else book / "gwflow" / "staging"}
        self._validate_locations()
        self.root = book / "gwflow"
        self.owner_path = self.root / "owner.json"
        self.owner = _files.read_json(self.owner_path)
        if self.owner is None:
            if _files.exists(self.root):
                with _files.directory(self.root) as fd:
                    if os.listdir(fd):
                        raise WorkflowError("Missing or malformed managed ownership evidence; legacy records are not adopted")
        elif (not _matches(self.owner, "owner", task=None) or not _uuid(self.owner.get("owner"))
              or self.owner.get("working_dir") != str(self.working_dir)
              or self.owner.get("locations") != {key: str(path) for key, path in self.locations.items()}):
            raise WorkflowError("Managed ownership or recorded storage locations do not match; relocation/adoption is unsupported")
        if self.owner is not None:
            for key in ("work", "results", "staging"):
                pending = self.owner.get(f"{key}_recreation")
                if pending is not None:
                    root = self.locations[key]
                    if (not isinstance(pending, dict) or not _uuid(pending.get("operation"))
                            or not _files.valid_identity(pending.get("identity"))
                            or pending.get("source") != str(root.with_name(f".{root.name}-gwflow-{pending['operation']}"))):
                        raise WorkflowError(f"Malformed {key}-root recreation evidence")
        self.validate_roots()

    @classmethod
    def for_workflow(cls, workflow):
        return cls(workflow.working_dir, work_root=workflow.work_root, results_root=workflow.results_root,
                   staging_root=workflow.results_staging_root)

    @classmethod
    def for_job(cls, owner_path):
        owner = _files.read_json(Path(owner_path))
        if not _matches(owner, "owner") or not isinstance(owner.get("locations"), dict):
            raise WorkflowError("Missing managed owner record")
        store = cls(owner["working_dir"], work_root=owner["locations"]["work"],
                    results_root=owner["locations"]["results"], staging_root=owner["locations"]["staging"])
        if store.owner_path != Path(owner_path):
            raise WorkflowError("Owner record location does not match")
        return store

    def _validate_locations(self):
        book, work, results, staging = (self.locations[key] for key in ("book", "work", "results", "staging"))
        if any(_overlap(a, b) for a, b in ((book, work), (book, results), (work, results))):
            raise WorkflowError("Work, results and bookkeeping roots must be disjoint and non-containing")
        if _overlap(staging, work) or _overlap(staging, results) or staging == book or staging in book.parents:
            raise WorkflowError("Results staging cannot overlap work/results or contain bookkeeping")
        if _device(staging) != _device(results):
            raise WorkflowError("Results staging must share the results filesystem; configure results_staging_root")

    def preserve_roots(self):
        return _files.preserve_roots(self.locations[key] for key in ("work", "results", "staging"))

    def validate_roots(self, *, required=()):
        for key, path in self.locations.items():
            if _files.exists(path):
                with _files.directory(path):
                    pass
            elif key in required:
                raise WorkflowError(f"Missing managed {key} root; restore storage access and rerun gwflow run")

    def require_submission_storage(self, attempt, *, needs_workspace):
        self.validate_roots(required=("work", "results", "staging") if needs_workspace else ("results", "staging"))
        if needs_workspace:
            path = self.workspace(attempt)
            if not _files.exists(path) or not _files.same_directory(_files.identity(path), self.workspace_identity(attempt)):
                raise WorkflowError(f"Task {attempt['task']} workspace is missing or changed; restore the recorded "
                                    "workspace or start a fresh attempt")

    def root_needs_recreation(self, key):
        return self.owner is not None and (self.owner.get(f"{key}_recreation") is not None
                                          or not _files.exists(self.locations[key]))

    def recreate_root(self, key, check_activity):
        """Install a durably identified empty root before any result invalidation."""
        self.validate_roots()
        if _files.read_json(self.owner_path) != self.owner:
            raise WorkflowError(f"{key.capitalize()}-root recreation ownership evidence changed")
        root = self.locations[key]
        pending = self.owner.get(f"{key}_recreation")
        if pending is None:
            if _files.exists(root):
                raise WorkflowError(f"{key.capitalize()}-root recreation destination changed")
            operation = uuid4().hex
            source = root.with_name(f".{root.name}-gwflow-{operation}")
            with _files.directory(source.parent, create=True) as parent:
                os.mkdir(source.name, dir_fd=parent)
                _files.sync_directory(parent)
            pending = {"operation": operation, "source": str(source), "identity": _files.identity(source)}
            self.owner = {**self.owner, f"{key}_recreation": pending}
            _files.publish(self.owner_path, self.owner)
        check_activity(key)
        self._validate_locations()
        self.validate_roots()
        if _files.read_json(self.owner_path) != self.owner:
            raise WorkflowError(f"{key.capitalize()}-root recreation ownership evidence changed")
        source = Path(pending["source"])
        if not _files.exists(root):
            if not _files.same_directory(_files.identity(source), pending["identity"]):
                raise WorkflowError(f"{key.capitalize()}-root recreation staging ownership changed")
            _files.commit_directory(source, root, expected=pending["identity"], exclusive=True)
        if not _files.same_directory(_files.identity(root), pending["identity"]) or _files.exists(source):
            raise WorkflowError(f"{key.capitalize()}-root recreation destination changed")
        del self.owner[f"{key}_recreation"]
        _files.publish(self.owner_path, self.owner)
        self.validate_roots()

    def _task_dir(self, name):
        return self.root / "owners" / self.owner["owner"] / "tasks" / name

    def records(self, attempt):
        return _records.AttemptRecords(self._task_dir(attempt["task"]), {**attempt, **self.identity(attempt)})

    def workspace(self, attempt):
        return self.locations["work"] / attempt["task"] / attempt["attempt"]

    def workspace_identity(self, attempt):
        ready = self.read(attempt, "ready.json", "ready")
        if (ready is None or ready.get("workspace") != str(self.workspace(attempt))
                or not _files.valid_identity(ready.get("workspace_identity"))):
            raise WorkflowError("Missing or malformed workspace ownership evidence")
        return ready["workspace_identity"]

    def cleanup_record(self, attempt):
        record = self.read(attempt, "cleanup.json", "cleanup")
        if record is None and not self.exists(attempt, "cleanup.json"):
            return None
        if (record is None or not _uuid(record.get("cleanup")) or record.get("state") not in ("removing", "removed")
                or record.get("operation") != attempt["operation"] or record.get("executions") != attempt["executions"]
                or not isinstance(record.get("directories"), dict)):
            raise WorkflowError("Missing or malformed cleanup evidence")
        removed = record.get("removed_paths", [])
        pending = record.get("removing_path")
        if (not isinstance(removed, list) or any(not isinstance(path, str) or path not in record["directories"]
                                                for path in removed)
                or len(set(removed)) != len(removed)
                or pending is not None and (not isinstance(pending, str) or pending not in record["directories"]
                                             or pending in removed)
                or record["state"] == "removed" and pending is not None):
            raise WorkflowError("Malformed cleanup progress evidence")
        return record

    def execution_dir(self, attempt, local):
        return self.workspace(attempt) / local / attempt["executions"][local]

    def result_dir(self, attempt):
        return self.locations["results"] / attempt["result_dir"]

    def transfer_dir(self, attempt):
        return self.locations["staging"] / attempt["attempt"] / attempt["operation"]

    def staging_record(self, attempt):
        record = self.read(attempt, "staging.json", "staging-directory", operation=attempt["operation"])
        if record is None and not self.exists(attempt, "staging.json"):
            return None
        if (record is None or not _uuid(record.get("allocation")) or not _files.valid_identity(record.get("identity"))
                or record.get("destination") != str(self.transfer_dir(attempt))
                or record.get("source") != str(self.transfer_dir(attempt).with_name(".staging-" + record["allocation"]))):
            raise WorkflowError("Missing or malformed transfer staging ownership")
        return record

    def ensure_staging(self, attempt):
        """Publish the directory's identity before installing its owned namespace."""
        destination = self.transfer_dir(attempt)
        record = self.staging_record(attempt)
        if record is None or not _files.exists(destination) and not _files.exists(record["source"]):
            if _files.exists(destination):
                raise WorkflowError("Unowned existing transfer staging directory")
            allocation = uuid4().hex
            source = destination.with_name(".staging-" + allocation)
            with _files.directory(source.parent, create=True) as parent:
                os.mkdir(source.name, dir_fd=parent)
                _files.sync_directory(parent)
            self.publish(attempt, "staging.json", "staging-directory", operation=attempt["operation"],
                         allocation=allocation, source=str(source), destination=str(destination), identity=_files.identity(source))
            record = self.staging_record(attempt)
        source = Path(record["source"])
        if _files.exists(destination):
            if not _files.same_directory(_files.identity(destination), record["identity"]) or _files.exists(source):
                raise WorkflowError("Transfer staging directory ownership changed")
        else:
            _files.commit_directory(source, destination, expected=record["identity"])
        return destination

    @_records.observing
    def staging_directories(self, attempt):
        result = {}
        for operation in self.records(attempt).names("operations"):
            if not _uuid(operation):
                raise WorkflowError("Malformed recorded transfer operation")
            record = self.staging_record({**attempt, "operation": operation})
            if record is not None:
                result[record["destination"]] = record["identity"]
                result[record["source"]] = record["identity"]
        return result

    def transfer_ownership(self, attempt):
        record = self.read(attempt, "transfer.json", "transfer", operation=attempt["operation"])
        if record is None and not self.exists(attempt, "transfer.json"):
            return None
        if (record is None or not _uuid(record.get("copy"))
                or record.get("staging") != str(self.transfer_dir(attempt) / record["copy"])
                or record.get("destination") != str(self.result_dir(attempt))
                or "replaces" not in record or record["replaces"] is not None and not _files.valid_identity(record["replaces"])
                or not _files.valid_identity(record.get("staged_identity"))):
            raise WorkflowError("Missing or malformed transfer ownership evidence")
        return record

    def repair_intent(self, attempt):
        record = self.read(attempt, "repair.json", "repair", operation=attempt["operation"])
        if "repair_from" not in attempt and record is None and not self.exists(attempt, "repair.json"):
            return None
        if (record is None or not _uuid(record.get("previous")) or record["previous"] == attempt["operation"]
                or record["previous"] != attempt.get("repair_from")
                or record.get("destination") != str(self.result_dir(attempt))
                or "result_identity" not in record or "sources" not in record
                or record["result_identity"] is not None and not _files.valid_identity(record["result_identity"])):
            raise WorkflowError("Missing or malformed repair intent")
        return record

    def start_repair(self, attempt, sources):
        """Select a new finishing operation only after its repair intent is durable."""
        self.validate_result_ownership({attempt["task"]: attempt["result_dir"]})
        if self.current(attempt["task"], attempt["result_dir"]) != attempt:
            raise WorkflowError("Task selection changed before repair")
        self.records(attempt).restore()
        previous, removal = attempt["operation"], self.result_removal(attempt)
        attempt = deepcopy(attempt)
        attempt["repair_from"] = previous
        attempt["operation"] = uuid4().hex
        attempt["jobs"]["gwflow_complete"] = execution_job_name(attempt["task"], "gwflow_complete", attempt["operation"])
        self.publish(attempt, "repair.json", "repair", operation=attempt["operation"], previous=previous,
                     result_identity=removal, destination=str(self.result_dir(attempt)), sources=sources)
        self.publish(attempt, "compaction.json", "compaction", operation=attempt["operation"])
        self.records(attempt).publish("attempt.json", attempt)
        return attempt

    def identity(self, attempt, **extra):
        return {"owner": self.owner["owner"], "task": attempt["task"], "attempt": attempt["attempt"], **extra}

    def job_identity(self, attempt, local):
        generation = ({"operation": attempt["operation"]} if local == "gwflow_complete"
                      else {"preparation": attempt["preparation"]} if local == "gwflow_prepare"
                      else {"execution": attempt["executions"][local]})
        return {"job": attempt["jobs"][local], **generation}

    def exists(self, attempt, filename):
        return self.records(attempt).exists(filename)

    def read(self, attempt, filename, kind, **extra):
        record = self.records(attempt).read(filename)
        return record if _matches(record, kind, **self.identity(attempt, **extra)) else None

    def publish(self, attempt, filename, kind, *, replace=True, **fields):
        self.validate_roots()
        if hasattr(self, "runtime_admission"):
            fields.setdefault("admission", self.runtime_admission)
        self.records(attempt).publish(filename, _record(kind, **self.identity(attempt), **fields), replace=replace)

    @_observations.observation()
    def current(self, name, result_dir):
        destination = self.locations["results"] / result_dir
        if self.owner is None:
            if _files.exists(destination) or _files.exists(self.locations["work"] / name):
                raise WorkflowError(f"Unowned existing Task destination: {destination}")
            return None
        task_dir = self._task_dir(name)
        current = _files.read_json(task_dir / "current.json")
        if current is None:
            if (_files.exists(destination) or _files.exists(self.locations["work"] / name)
                    or _files.exists(task_dir) and not self.unselected_initialization(name)):
                raise WorkflowError(f"Missing ownership/attempt evidence for Task {name!r}; existing files are not adopted")
            return None
        if (not _matches(current, "current", owner=self.owner["owner"], task=name)
                or not _uuid(current.get("attempt"))):
            raise WorkflowError(f"Invalid current-attempt evidence for Task {name!r}")
        with self.records(current).access():
            attempt = self.read(current, "attempt.json", "attempt")
            if attempt is None or not _valid_attempt(attempt):
                raise WorkflowError(f"Missing, malformed or unsupported managed attempt for Task {name!r}; existing data is not adopted")
            if attempt.get("result_dir") != result_dir:
                raise WorkflowError(f"Recorded Task results location changed for {name!r}")
            if self.read(attempt, "ready.json", "ready") is not None:
                self.workspace_identity(attempt)
            return attempt

    def unselected_initialization(self, name):
        """Recognize abandoned owned plans, never completed work or submissions."""
        task_dir = self._task_dir(name)
        if _files.exists(task_dir / "current.json") or _files.exists(self.locations["work"] / name):
            return False
        if _files.initialization_entries(task_dir) != {"attempts"}:
            return False
        attempts = _records.attempt_ids(task_dir)
        if not attempts or any(not _uuid(value) for value in attempts):
            return False
        for attempt_id in attempts:
            attempt = self.read({"task": name, "attempt": attempt_id}, "attempt.json", "attempt")
            if attempt is None or not _valid_attempt(attempt) or _files.exists(self.result_dir(attempt)):
                return False
            for filename in self.records(attempt).names(initializing=True):
                if filename == "initialization.json":
                    record = self.initialization(attempt)
                    if record["previous"] is not None or record["result_identity"] is not None:
                        return False
                elif filename != "attempt.json":
                    return False
        return True

    def input_baseline(self, attempt):
        record = self.read(attempt, "inputs.json", "inputs", preparation=attempt["preparation"])
        if (record is None or record.get("producers") != attempt["producers"]
                or not inputs.valid(record.get("inputs"), self.input_paths(attempt))):
            raise WorkflowError("Missing or malformed input preparation baseline")
        return record

    @_observations.observation()
    def recorded_current(self, name):
        current = _files.read_json(self._task_dir(name) / "current.json")
        if (not _matches(current, "current", owner=self.owner["owner"], task=name)
                or not _uuid(current.get("attempt"))):
            raise WorkflowError(f"Missing selected producer attempt for Task {name!r}")
        record = self.read(current, "attempt.json", "attempt")
        if record is None or not _valid_attempt(record):
            raise WorkflowError(f"Malformed selected attempt for Task {name!r}")
        return self.current(name, record["result_dir"])

    def recorded_tasks(self, *, names=None):
        if self.owner is None:
            return []
        root = self.root / "owners" / self.owner["owner"] / "tasks"
        if not _files.exists(root):
            return []
        with _files.directory(root) as directory:
            recorded_names = sorted(os.listdir(directory))
        if any(not is_valid_name(name) for name in recorded_names):
            raise WorkflowError("Malformed recorded Task name")
        return [self.recorded_current(name) for name in recorded_names
                if (names is None or name in names) and not self.unselected_initialization(name)]

    def recorded_attempts(self, *, names=None):
        result = []
        for current in self.recorded_tasks(names=names):
            for attempt_id in _records.attempt_ids(self._task_dir(current["task"])):
                if not _uuid(attempt_id):
                    raise WorkflowError("Malformed recorded Task attempt")
                attempt = self.read({"task": current["task"], "attempt": attempt_id}, "attempt.json", "attempt")
                if attempt is None or not _valid_attempt(attempt):
                    raise WorkflowError("Missing or malformed recorded Task attempt")
                result.append(attempt)
        return result

    def validate_result_ownership(self, destinations, *, attempts=None):
        """Check a planning snapshot, or reread ownership at mutation boundaries."""
        owners = dict(destinations)
        for attempt in self.recorded_tasks() if attempts is None else attempts:
            name, destination = attempt["task"], attempt["result_dir"]
            if name in owners and owners[name] != destination:
                raise WorkflowError(f"Recorded Task results location changed for {name!r}")
            owners[name] = destination
        # Component order puts every ancestor directly before its first
        # descendant. String order would allow a sibling such as "a-" to
        # separate "a" from "a/child" and hide the conflict.
        ordered = sorted(((self.locations["results"] / destination, name)
                          for name, destination in owners.items()), key=lambda item: item[0].parts)
        for (previous_path, previous), (path, name) in zip(ordered, ordered[1:]):
            if _overlap(path, previous_path):
                raise ResultOwnershipConflict(f"Results directory ownership conflict: Task {name!r} at {path} "
                                              f"overlaps Task {previous!r} at {previous_path}")

    def producer_attempt(self, attempt, name):
        producer = self.recorded_current(name)
        if producer["attempt"] != attempt["producers"][name]:
            raise WorkflowError(f"Expected producer {name} attempt {attempt['producers'][name]} changed; a fresh consumer attempt is required")
        return producer

    def retained_path(self, attempt, reference):
        producer = self.producer_attempt(attempt, reference["task"])
        if reference["output"] not in producer["structure"]["retained"]:
            raise WorkflowError("Producer does not declare the selected retained output")
        return self.result_dir(producer) / producer["structure"]["retained"][reference["output"]]["path"]

    def input_paths(self, attempt):
        structure = attempt["structure"]
        return [*inputs.external_paths(structure),
                *(str(self.retained_path(attempt, ref)) for ref in structure["inputs"] if isinstance(ref, dict))]

    @_observations.observation()
    def require_producers(self, attempt):
        for _ in range(3):
            if self._producers_unchanged(attempt):
                return
        raise WorkflowError("Producer evidence kept changing during validation; retry inspection")

    def _producers_unchanged(self, attempt):
        # Traverse shared ancestors once per request, in dependency order. Never
        # retain validation across requests or hold one attempt's lock while
        # inspecting another. The explicit stack also bounds Python call depth.
        checked = {}
        checking = {attempt["task"]}
        stack = [(attempt, iter(attempt["producers"]))]
        while stack:
            consumer, dependencies = stack[-1]
            name = next(dependencies, None)
            if name is not None:
                producer = self.producer_attempt(consumer, name)
                if name in checking:
                    raise WorkflowError("Recorded Task dependency graph contains a cycle")
                if name not in checked or checked[name][0] != producer:
                    checking.add(name)
                    stack.append((producer, iter(producer["producers"])))
                else:
                    # A later edge must still see changed local evidence;
                    # only the ancestor traversal is shared, not its authority.
                    self._require_producer_completion(producer)
                continue
            stack.pop()
            checking.remove(consumer["task"])
            if stack:
                version = self.records(consumer).version()
                observed = self._require_producer_completion(consumer)
                checked[consumer["task"]] = consumer, version, observed
        # A shared producer's unchanged record cannot certify its ancestors.
        # Detect transitive changes made while another branch was inspected,
        # including benign publication that can be accepted on a fresh pass.
        for producer, version, observed in checked.values():
            selected = _files.read_json(self._task_dir(producer["task"]) / "current.json")
            if (not _matches(selected, "current", **self.identity(producer))
                    or self.records(producer).version() != version
                    or self._input_metadata(producer, include_logical=False) != observed):
                return False
        return True

    def _require_producer_completion(self, attempt):
        # Consumers depend on the producer attempt and its retained output. The
        # producer's original representation need not still be selected.
        observed = self._check_inputs(attempt, check_producers=False, include_logical=False)
        if not self.completed_results(attempt) or not self.compaction_succeeded(attempt):
            raise WorkflowError(f"Expected producer {attempt['task']} attempt {attempt['attempt']} lacks checked Completion or required record compaction")
        return observed

    def observe_inputs(self, attempt, *, include_logical=True):
        self.require_producers(attempt)
        return self._input_metadata(attempt, include_logical=include_logical)

    def _input_metadata(self, attempt, *, include_logical=True):
        references = attempt["structure"]["inputs"]
        observed = inputs.observe(inputs.external_paths(attempt["structure"], include_logical=include_logical), self.locations)
        for reference in references:
            if isinstance(reference, dict):
                path = self.retained_path(attempt, reference)
                observed[str(path)] = {"resolved": str(path), **_files.metadata(path.parent, [path.name])[path.name]}
        return observed

    def check_inputs(self, attempt, *, include_logical=True):
        self._check_inputs(attempt, check_producers=True, include_logical=include_logical)

    def _check_inputs(self, attempt, *, check_producers, include_logical=True):
        baseline = self.input_baseline(attempt)
        try:
            if check_producers:
                self.require_producers(attempt)
            observed = self._input_metadata(attempt, include_logical=include_logical)
        except WorkflowError as error:
            raise InspectionBlocker("input_unavailable", f"External inputs unavailable after preparation; a fresh attempt is required: {error}") from error
        if any(baseline["inputs"][path] != value for path, value in observed.items()):
            raise WorkflowError("External inputs changed after preparation; a fresh attempt is required")
        return observed

    def prepare(self, attempt):
        if self.exists(attempt, "inputs.json"):
            self.check_inputs(attempt)
            return
        observed = self.observe_inputs(attempt)
        try:
            self.publish(attempt, "inputs.json", "inputs", replace=False,
                         preparation=attempt["preparation"], inputs=observed, producers=attempt["producers"],
                         admission=getattr(self, "runtime_admission", None))
        except FileExistsError:
            self.check_inputs(attempt)

    def write_execution(self, attempt, local, command, *, tracking):
        self.publish(attempt, f"executions/{attempt['executions'][local]}/definition.json", "execution",
                     execution=attempt["executions"][local], target=local, command=command, command_tracking=bool(tracking),
                     dependencies={name: attempt["executions"][name]
                                   for name in target_dependencies(attempt["structure"], local)})

    def execution(self, attempt, local):
        record = self.read(attempt, f"executions/{attempt['executions'][local]}/definition.json", "execution",
                           execution=attempt["executions"][local], target=local)
        dependencies = {name: attempt["executions"][name] for name in target_dependencies(attempt["structure"], local)}
        if (record is None or record.get("dependencies") != dependencies
                or type(record.get("command_tracking")) is not bool
                or not valid_command(record.get("command"), attempt["structure"]["targets"][local], local)
                or record["command_tracking"] and record["command"] != attempt["commands"][local]):
            raise WorkflowError(f"Missing or incompatible execution definition for {local!r}")
        return record

    def require_current_execution(self, attempt, local):
        current = self.current(attempt["task"], attempt["result_dir"])
        for name in [local, *target_dependencies(attempt["structure"], local)]:
            if current["executions"][name] != attempt["executions"][name]:
                raise WorkflowError(f"Execution generation changed for {name!r}")

    def replace_executions(self, observation, *, tracking):
        attempt = deepcopy(observation.attempt)
        if self.current(attempt["task"], attempt["result_dir"]) != attempt:
            raise WorkflowError("Task selection changed before retry")
        for local in observation.retry:
            execution = uuid4().hex
            attempt["executions"][local] = execution
            attempt["jobs"][local] = execution_job_name(attempt["task"], local, execution)
        for local in observation.retry:
            self.write_execution(attempt, local, observation.commands[local], tracking=tracking)
        self.records(attempt).publish("attempt.json", attempt)
        return attempt

    @_records.observing
    def checked_target(self, attempt, local, *, check_files=True):
        record = self.read(attempt, f"executions/{attempt['executions'][local]}/success.json", "target-success",
                           execution=attempt["executions"][local], target=local)
        paths = attempt["structure"]["targets"][local]["outputs"]
        if (record is None or not _valid_metadata(record.get("outputs"), paths)
                or record.get("dependencies") != self.execution(attempt, local)["dependencies"]):
            raise WorkflowError(f"Target {local!r} lacks checked success evidence")
        if check_files and _files.metadata(self.execution_dir(attempt, local) / "committed", paths) != record["outputs"]:
            raise WorkflowError(f"Target {local!r} work metadata changed")
        return record

    @_records.observing
    def source_evidence(self, attempt):
        sources = {}
        for local in attempt["executions"]:
            target = self.checked_target(attempt, local, check_files=False)
            sources[local] = {"execution": target["execution"], "outputs": target["outputs"]}
        return sources

    def retained_changes(self, attempt):
        """Explain missing or changed retained metadata without trusting file presence."""
        completion = self.read(attempt, "completion.json", "completion", operation=attempt["operation"])
        paths = [item["path"] for item in attempt["structure"]["retained"].values()]
        if completion is None or not _valid_metadata(completion.get("outputs"), paths):
            return ["Completion has no valid retained metadata"]
        changes = []
        for relative in paths:
            path = self.result_dir(attempt) / relative
            try:
                if not _files.exists(path):
                    changes.append(f"missing retained output: {path}")
                    continue
                observed = _files.metadata(self.result_dir(attempt), [relative])[relative]
                previous = completion["outputs"][relative]
                fields = [f"{key}: {previous[key]} -> {value}" for key, value in observed.items() if previous[key] != value]
                if fields:
                    changes.append(f"retained metadata changed: {path} ({', '.join(fields)})")
            except (WorkflowError, OSError) as error:
                changes.append(f"retained output unavailable: {path}: {error}")
        return changes

    @_observations.observation()
    def completed(self, attempt):
        self.check_inputs(attempt, include_logical=False)
        return self.completed_results(attempt)

    def completed_results(self, attempt):
        """Check Completion evidence and retained results independently of input validity."""
        # A producer mutation must invalidate dependent Completion even when
        # this attempt's own evidence is unchanged. Never nest attempt locks.
        with self.records(attempt).access():
            key = (self, json.dumps(attempt, sort_keys=True), self.records(attempt).version())
            return _observations.reuse("completion", key, lambda: self._completion_records(attempt))

    def _completion_records(self, attempt):
        manifest = self.completion_manifest(attempt)
        return (manifest is not None
                and _files.same_directory(manifest["staged_identity"], _files.identity(self.result_dir(attempt)))
                and _files.metadata(self.result_dir(attempt), manifest["outputs"]) == manifest["outputs"])

    @_records.observing
    def completion_manifest(self, attempt):
        """Return checked Completion evidence independently of damage to the installed files."""
        operation = attempt["operation"]
        completion = self.read(attempt, "completion.json", "completion", operation=operation)
        installed = self.read(attempt, "installed.json", "installed", operation=operation)
        manifest = self.read(attempt, "manifest.json", "manifest", operation=operation)
        destinations = [item["path"] for item in attempt["structure"]["retained"].values()]
        if (completion is None or installed is None or manifest is None
                or completion.get("producers") != attempt["producers"]
                or completion.get("outputs") != installed.get("outputs")
                or installed.get("outputs") != manifest.get("outputs")
                or not _valid_metadata(completion.get("outputs"), destinations)):
            return None
        sources = self.source_evidence(attempt)
        if (manifest.get("sources") != sources
                or manifest.get("retained") != attempt["structure"]["retained"]
                or manifest.get("destination") != str(self.result_dir(attempt))
                or not _files.valid_identity(manifest.get("staged_identity"))):
            return None
        return manifest

    def check_compaction_obligation(self, attempt):
        if self.read(attempt, "compaction.json", "compaction", operation=attempt["operation"]) is None:
            raise WorkflowError("Missing or malformed record compaction obligation")

    def compaction_succeeded(self, attempt, intent=None):
        from . import admission

        with self.records(attempt).access() as state:
            self.check_compaction_obligation(attempt)
            selected = admission.read_intent(self, attempt, "gwflow_complete")
            if selected is None or intent is not None and intent != selected:
                return False
            outcome = self.read(attempt, f"admissions/{selected['admission']}/outcome.json", "job-outcome",
                                **admission.identity(selected), operation=attempt["operation"])
            return (state.document["phase"] == "compacted" and outcome is not None
                    and outcome.get("state") == "complete" and outcome.get("compaction") is True
                    and admission.slurm_completion_failure(self, attempt, selected) is None)

    def execution_ready(self, attempt):
        """Checked results alone cannot satisfy unfinished completion work."""
        return self.completed(attempt) and self.compaction_succeeded(attempt)

    def compact(self, attempt, intent):
        """Publish completion-job success only after required record conversion."""
        from . import admission

        def validate():
            self.validate_roots()
            if (self.current(attempt["task"], attempt["result_dir"]) != attempt
                    or admission.read_intent(self, attempt, "gwflow_complete") != intent):
                raise WorkflowError("Current attempt, operation or completion admission changed before compaction")
            if not self._completion_records(attempt):
                raise WorkflowError("Record compaction requires checked Completion")
            self.check_compaction_obligation(attempt)

        # Producer observations happen before the exclusive local lock.
        if not self.completed(attempt):
            raise WorkflowError("Record compaction requires checked Completion")
        name = f"admissions/{intent['admission']}/outcome.json"
        fields = {**admission.identity(intent), "operation": attempt["operation"]}
        outcome = _record("job-outcome", **self.identity(attempt), **fields, state="complete", compaction=True)
        try:
            self.records(attempt).compact(name, outcome, validate=validate)
        except Exception as error:
            try:
                with self.records(attempt).access(write=True):
                    validate()
                    self.publish(attempt, name, "job-outcome", **fields, state="failed",
                                 failure="compaction", diagnostic=str(error))
            except Exception as diagnostic_error:
                error.add_note(f"Could not record compaction failure: {diagnostic_error}")
            raise

    def result_removal(self, attempt):
        destination = self.result_dir(attempt)
        if not _files.exists(destination):
            return None
        if self.read(attempt, "ready.json", "ready") is None:
            expected = self.initialization(attempt)["result_identity"]
            if not _files.same_directory(expected, _files.identity(destination)):
                raise WorkflowError(f"Previous results ownership changed during initialization: {destination}")
            return expected
        if not self.exists(attempt, "completion.json"):
            transfer = self.transfer_ownership(attempt)
            if transfer is not None and any(_files.same_directory(_files.identity(destination), identity)
                                            for identity in (transfer["staged_identity"], transfer["replaces"])):
                return _files.identity(destination)
            repair = self.repair_intent(attempt)
            if repair is not None and _files.same_directory(repair["result_identity"], _files.identity(destination)):
                return repair["result_identity"]
        manifest = self.read(attempt, "manifest.json", "manifest", operation=attempt["operation"])
        if (manifest is None or manifest.get("destination") != str(destination)
                or manifest.get("retained") != attempt["structure"]["retained"]
                or not _valid_metadata(manifest.get("outputs"), [item["path"] for item in attempt["structure"]["retained"].values()])
                or not isinstance(manifest.get("sources"), dict) or manifest["sources"].keys() != attempt["executions"].keys()
                or any(not isinstance(source, dict) or source.get("execution") != attempt["executions"][local]
                       or not _valid_metadata(source.get("outputs"), attempt["structure"]["targets"][local]["outputs"])
                       for local, source in manifest["sources"].items())
                or not _files.same_directory(manifest.get("staged_identity"), _files.identity(destination))):
            raise WorkflowError(f"Cannot establish ownership of previous results: {destination}")
        return manifest["staged_identity"]

    def initialization(self, attempt):
        record = self.read(attempt, "initialization.json", "initialization")
        if (record is None or not {"previous", "result_identity"} <= record.keys()
                or record.get("destination") != str(self.result_dir(attempt))
                or record.get("previous") is not None and not _uuid(record["previous"])
                or record.get("result_identity") is not None and
                not _files.valid_identity(record["result_identity"])):
            raise WorkflowError("Missing or malformed Task initialization evidence")
        return record

    def initialization_previous(self, attempt):
        previous = self.initialization(attempt)["previous"]
        if previous is None:
            return None
        record = self.read({"task": attempt["task"], "attempt": previous}, "attempt.json", "attempt")
        if record is None or not _valid_attempt(record):
            raise WorkflowError("Missing previous-attempt evidence for initialization")
        return record

    def finish_initialization(self, attempt, check_result_removal):
        record = self.initialization(attempt)
        if record["result_identity"] is not None:
            check_result_removal(attempt)
        # Scheduler queries can take time. Verify current filesystem evidence
        # and inputs after the query, immediately before installing or removing work.
        self.validate_roots()
        self.validate_result_ownership({attempt["task"]: attempt["result_dir"]})
        if self.initialization(attempt) != record:
            raise WorkflowError("Task initialization evidence changed before result removal")
        if self.current(attempt["task"], attempt["result_dir"]) != attempt:
            raise WorkflowError("Task selection changed during initialization")
        if self.read(attempt, "ready.json", "ready") is not None:
            return attempt
        if self.exists(attempt, "admissions"):
            raise WorkflowError("Unready Task has submission evidence; initialization cannot remove results")
        inputs.check_fresh_inputs(attempt["structure"], self.locations, refresh=True)
        self.validate_roots(required=("work", "results", "staging"))
        destination = self.result_dir(attempt)
        if _files.exists(destination):
            if record["result_identity"] is None:
                raise WorkflowError("Unexpected unowned results appeared during initialization")
            _files.remove_directory(destination, record["result_identity"])
        _files.mkdir(self.workspace(attempt))
        for local in ordered_targets(attempt["structure"]):
            self.write_execution(attempt, local, attempt["commands"][local], tracking=attempt["command_tracking"])
        self.publish(attempt, "compaction.json", "compaction", operation=attempt["operation"])
        self.publish(attempt, "ready.json", "ready", workspace=str(self.workspace(attempt)),
                     workspace_identity=_files.identity(self.workspace(attempt)))
        return attempt

    def select_fresh_attempt(self, observation, result_dir, *, tracking, managed_tmpdir, producers):
        self.validate_roots()
        self.validate_result_ownership({observation.name: result_dir})
        if self.current(observation.name, result_dir) != observation.attempt:
            raise WorkflowError("Task selection changed before initialization")
        attempt_id, operation, preparation = uuid4().hex, uuid4().hex, uuid4().hex
        executions = {local: uuid4().hex for local in ordered_targets(observation.structure)}
        jobs = {local: execution_job_name(observation.name, local, execution) for local, execution in executions.items()}
        jobs["gwflow_prepare"] = execution_job_name(observation.name, "gwflow_prepare", preparation)
        jobs["gwflow_complete"] = execution_job_name(observation.name, "gwflow_complete", operation)
        fingerprint = _fingerprint(observation.structure, observation.commands, tracking)
        attempt = _record("attempt", owner=self.owner["owner"], task=observation.name, attempt=attempt_id,
                          operation=operation, preparation=preparation, executions=executions, jobs=jobs, result_dir=result_dir,
                          structure=observation.structure, commands=observation.commands, producers=producers,
                          command_tracking=bool(tracking), fingerprint=fingerprint, managed_tmpdir=managed_tmpdir)
        self.allocate_attempt(attempt)
        self.publish(attempt, "initialization.json", "initialization", destination=str(self.result_dir(attempt)),
                     previous=observation.attempt["attempt"] if observation.attempt else None,
                     result_identity=observation.removal)
        inputs.check_representation_files(observation.structure, self.locations, refresh=True)
        _files.publish(self._task_dir(observation.name) / "current.json",
                       _record("current", **self.identity(attempt)))
        return attempt

    def recorded_scheduler_directory(self, *, default=None):
        if self.owner is None:
            return default
        path = self.root / "scheduler.json"
        record = _files.read_json(path)
        if record is None and not _files.exists(path):
            return default
        if (not _matches(record, "scheduler", owner=self.owner["owner"])
                or not isinstance(record.get("directory"), str) or not Path(record["directory"]).is_absolute()):
            raise WorkflowError("Malformed scheduler directory in managed ownership evidence")
        return record["directory"]

    def check_scheduler_directory(self, scheduler_dir, *, claim=False):
        if claim and self.owner is None:
            self.initialize_storage()
        recorded = self.recorded_scheduler_directory()
        directory = str(Path(scheduler_dir).resolve())
        if recorded is None:
            if claim:
                _files.publish(self.root / "scheduler.json", _record("scheduler", owner=self.owner["owner"],
                                                                    directory=directory), replace=False)
        elif recorded != directory:
            raise WorkflowError(f"Use a workflow file in the recorded scheduler directory: {recorded}")

    def initialize_storage(self):
        """Publish ownership before populating the managed namespace.

        Interrupted private allocations are never adopted. The canonical root
        stays absent or empty until a complete owner record is installed; no
        temporary ownership files or staging directories can obstruct retry.
        The frontend submission guard serializes this operation.
        """
        owner = _record("owner", owner=uuid4().hex, task=None, working_dir=str(self.working_dir),
                        locations={key: str(path) for key, path in self.locations.items()})
        allocation = self.root.with_name(".gwflow-bootstrap-" + owner["owner"])
        try:
            with _files.directory(allocation.parent, create=True) as parent:
                os.mkdir(allocation.name, dir_fd=parent)
                _files.sync_directory(parent)
            identity = _files.identity(allocation)
            with _files.directory(allocation) as source:
                if not _files.same_directory({"inode": os.fstat(source).st_ino}, identity):
                    raise WorkflowError("Managed storage allocation changed during initialization")
                _files.publish(allocation / "owner.json", owner, replace=False, parent_directory=nullcontext(source))
                if not _files.same_directory(_files.identity(allocation), identity):
                    raise WorkflowError("Managed storage allocation changed during initialization")
                with _files.directory(self.root, create=True) as destination:
                    if os.listdir(destination):
                        raise WorkflowError("Managed storage appeared during initialization; existing files are not adopted")
                    # A no-clobber link exposes only the complete, synchronized file.
                    os.link("owner.json", "owner.json", src_dir_fd=source, dst_dir_fd=destination,
                            follow_symlinks=False)
                    if not _files.same_directory({"inode": os.fstat(destination).st_ino}, _files.identity(self.root)):
                        raise WorkflowError("Managed storage directory changed during initialization")
                    _files.sync_directory(destination)
            self.owner = owner
            _files.remove_directory(allocation, identity)
            for path in self.locations.values():
                _files.mkdir(path)
            self.validate_roots()
        except OSError as exc:
            raise WorkflowError(f"Managed storage initialization failed: {exc}. "
                                "Resolve the storage problem and rerun the ordinary workflow command.") from exc

    def allocate_attempt(self, attempt):
        """Expose only complete initial records in the recorded Task inventory.

        Private allocations are never selected, adopted, or enumerated as
        attempts. An interrupted allocation can remain there without weakening
        the checks on missing evidence in an established Task namespace.
        """
        task_dir = self._task_dir(attempt["task"])
        allocation = task_dir.parent.parent / (".initializing-" + attempt["attempt"])
        with _files.directory(allocation.parent, create=True) as parent:
            os.mkdir(allocation.name, dir_fd=parent)
            _files.sync_directory(parent)
        identity = _files.identity(allocation)
        staged_task = allocation / "tasks" / attempt["task"]
        records = _records.AttemptRecords(staged_task, attempt)
        records.initialize()
        records.publish("attempt.json", attempt)
        if _files.exists(task_dir):
            _files.commit_directory(staged_task / "attempts" / attempt["attempt"],
                                    task_dir / "attempts" / attempt["attempt"])
        else:
            # Installing the first Task must not expose an empty Task directory.
            _files.commit_directory(staged_task, task_dir)
        _files.remove_directory(allocation, identity)
