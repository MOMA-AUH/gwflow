"""Owned storage and persistent evidence for the managed Task lifecycle."""

import json
import os
from contextlib import contextmanager, nullcontext
from copy import copy, deepcopy
from pathlib import Path
from uuid import uuid4

from gwf.exceptions import WorkflowError

from gwflow.attempts import records as attempt_records
from gwflow.attempts import output_cleanup, submission_records
from gwflow.attempts.identifiers import valid_identifier
from gwflow.attempts.validation import (
    definition_fingerprint,
    execution_job_name,
    valid_attempt,
    valid_command,
    valid_metadata,
)
from gwflow.authoring.dependency_graph import is_composite, ordered_targets, target_dependencies
from gwflow.authoring.names import task_directory, task_from_directory, valid_task_name
from gwflow.inputs import external_files
from gwflow.inspection import observation_cache
from gwflow.inspection.errors import InspectionBlocker, ResultOwnershipConflict
from gwflow.storage import owned_files

# Composite Tasks have an explicit destination of None.
_RECORDED_DESTINATION = object()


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


class Store:
    """Own locations, initialize attempts, and validate their durable evidence."""

    pending_removal = None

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
        self.owner = owned_files.read_json(self.owner_path)
        if self.owner is None:
            if owned_files.exists(self.root):
                with owned_files.directory(self.root) as fd:
                    if os.listdir(fd):
                        raise WorkflowError("Missing or malformed managed ownership evidence; legacy records are not adopted")
        elif (not _matches(self.owner, "owner", task=None) or not valid_identifier(self.owner.get("owner"))
              or self.owner.get("working_dir") != str(self.working_dir)
              or self.owner.get("locations") != {key: str(path) for key, path in self.locations.items()}):
            raise WorkflowError("Managed ownership or recorded storage locations do not match; relocation/adoption is unsupported")
        if self.owner is not None:
            for key in ("work", "results", "staging"):
                pending = self.owner.get(f"{key}_recreation")
                if pending is not None:
                    root = self.locations[key]
                    if (not isinstance(pending, dict) or not valid_identifier(pending.get("operation"))
                            or not owned_files.valid_identity(pending.get("identity"))
                            or pending.get("source") != str(root.with_name(f".{root.name}-gwflow-{pending['operation']}"))):
                        raise WorkflowError(f"Malformed {key}-root recreation evidence")
        self.validate_roots()

    @classmethod
    def for_workflow(cls, workflow):
        return cls(workflow.working_dir, work_root=workflow.work_root, results_root=workflow.results_root,
                   staging_root=workflow.results_staging_root)

    def checking_cleanup(self, attempt, relative=None):
        """Isolate provisional Completion checks from ordinary observations.

        A verified move can justify finishing this file's removal, or inspecting
        its own producer's disposable work. It cannot certify any other input.
        """
        if "/" not in attempt["task"] or not self.exists(attempt, "output-cleanup.json"):
            return self
        inspection = copy(self)
        inspection.pending_removal = (attempt, relative)
        return inspection

    @classmethod
    def for_job(cls, owner_path):
        owner = owned_files.read_json(Path(owner_path))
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
        return owned_files.preserve_roots(self.locations[key] for key in ("work", "results", "staging"))

    def validate_roots(self, *, required=()):
        for key, path in self.locations.items():
            try:
                with owned_files.directory(path):
                    pass
            except FileNotFoundError:
                if key in required:
                    raise WorkflowError(f"Missing managed {key} root; restore storage access and rerun gwflow run")

    def require_submission_storage(self, attempt, *, needs_workspace):
        self.validate_roots(required=("work", "results", "staging") if needs_workspace else ("results", "staging"))
        if needs_workspace:
            path = self.workspace(attempt)
            if not owned_files.exists(path) or not owned_files.same_directory(owned_files.identity(path), self.workspace_identity(attempt)):
                raise WorkflowError(f"Task {attempt['task']} workspace is missing or changed; restore the recorded "
                                    "workspace or start a fresh attempt")

    def root_needs_recreation(self, key):
        return self.owner is not None and (self.owner.get(f"{key}_recreation") is not None
                                          or not owned_files.exists(self.locations[key]))

    def recreate_root(self, key, check_activity):
        """Install a durably identified empty root before any result invalidation."""
        self.validate_roots()
        if owned_files.read_json(self.owner_path) != self.owner:
            raise WorkflowError(f"{key.capitalize()}-root recreation ownership evidence changed")
        root = self.locations[key]
        pending = self.owner.get(f"{key}_recreation")
        if pending is None:
            if owned_files.exists(root):
                raise WorkflowError(f"{key.capitalize()}-root recreation destination changed")
            operation = uuid4().hex
            source = root.with_name(f".{root.name}-gwflow-{operation}")
            with owned_files.directory(source.parent, create=True) as parent:
                os.mkdir(source.name, dir_fd=parent)
                owned_files.sync_directory(parent)
            pending = {"operation": operation, "source": str(source), "identity": owned_files.identity(source)}
            self.owner = {**self.owner, f"{key}_recreation": pending}
            owned_files.publish(self.owner_path, self.owner)
        check_activity(key)
        self._validate_locations()
        self.validate_roots()
        if owned_files.read_json(self.owner_path) != self.owner:
            raise WorkflowError(f"{key.capitalize()}-root recreation ownership evidence changed")
        source = Path(pending["source"])
        if not owned_files.exists(root):
            if not owned_files.same_directory(owned_files.identity(source), pending["identity"]):
                raise WorkflowError(f"{key.capitalize()}-root recreation staging ownership changed")
            owned_files.commit_directory(source, root, expected=pending["identity"], exclusive=True)
        if not owned_files.same_directory(owned_files.identity(root), pending["identity"]) or owned_files.exists(source):
            raise WorkflowError(f"{key.capitalize()}-root recreation destination changed")
        del self.owner[f"{key}_recreation"]
        owned_files.publish(self.owner_path, self.owner)
        self.validate_roots()

    def _task_dir(self, name):
        return self.root / "owners" / self.owner["owner"] / "tasks" / task_directory(name)

    def records(self, attempt):
        return attempt_records.AttemptRecords(self._task_dir(attempt["task"]), {**attempt, **self.identity(attempt)})

    def workspace(self, attempt):
        return self.locations["work"] / task_directory(attempt["task"]) / attempt["attempt"]

    def workspace_identity(self, attempt):
        return self._workspace_identity(attempt, self.read(attempt, "ready.json", "ready"))

    def _workspace_identity(self, attempt, ready):
        if (ready is None or ready.get("workspace") != str(self.workspace(attempt))
                or not owned_files.valid_identity(ready.get("workspace_identity"))):
            raise WorkflowError("Missing or malformed workspace ownership evidence")
        return ready["workspace_identity"]

    def cleanup_record(self, attempt):
        record = self.read(attempt, "cleanup.json", "cleanup")
        if record is None and not self.exists(attempt, "cleanup.json"):
            return None
        if (record is None or not valid_identifier(record.get("cleanup")) or record.get("state") not in ("removing", "removed")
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
        """Only ordinary Tasks own an installed results directory."""
        if attempt["result_dir"] is None:
            return None
        return self.locations["results"] / attempt["result_dir"]

    def _recorded_destination(self, attempt):
        destination = self.result_dir(attempt)
        return str(destination) if destination is not None else None

    def transfer_dir(self, attempt):
        return self.locations["staging"] / attempt["attempt"] / attempt["operation"]

    def staging_record(self, attempt):
        record = self.read(attempt, "staging.json", "staging-directory", operation=attempt["operation"])
        if record is None and not self.exists(attempt, "staging.json"):
            return None
        if (record is None or not valid_identifier(record.get("allocation")) or not owned_files.valid_identity(record.get("identity"))
                or record.get("destination") != str(self.transfer_dir(attempt))
                or record.get("source") != str(self.transfer_dir(attempt).with_name(".staging-" + record["allocation"]))):
            raise WorkflowError("Missing or malformed transfer staging ownership")
        return record

    def ensure_staging(self, attempt):
        """Publish the directory's identity before installing its owned namespace."""
        destination = self.transfer_dir(attempt)
        record = self.staging_record(attempt)
        if record is None or not owned_files.exists(destination) and not owned_files.exists(record["source"]):
            if owned_files.exists(destination):
                raise WorkflowError("Unowned existing transfer staging directory")
            allocation = uuid4().hex
            source = destination.with_name(".staging-" + allocation)
            with owned_files.directory(source.parent, create=True) as parent:
                os.mkdir(source.name, dir_fd=parent)
                owned_files.sync_directory(parent)
            self.publish(attempt, "staging.json", "staging-directory", operation=attempt["operation"],
                         allocation=allocation, source=str(source), destination=str(destination), identity=owned_files.identity(source))
            record = self.staging_record(attempt)
        source = Path(record["source"])
        if owned_files.exists(destination):
            if not owned_files.same_directory(owned_files.identity(destination), record["identity"]) or owned_files.exists(source):
                raise WorkflowError("Transfer staging directory ownership changed")
        else:
            owned_files.commit_directory(source, destination, expected=record["identity"])
        return destination

    @attempt_records.observing
    def staging_directories(self, attempt):
        result = {}
        for operation in self.records(attempt).names("operations"):
            if not valid_identifier(operation):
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
        if (record is None or not valid_identifier(record.get("copy"))
                or record.get("staging") != str(self.transfer_dir(attempt) / record["copy"])
                or record.get("destination") != str(self.result_dir(attempt))
                or "replaces" not in record or record["replaces"] is not None and not owned_files.valid_identity(record["replaces"])
                or not owned_files.valid_identity(record.get("staged_identity"))):
            raise WorkflowError("Missing or malformed transfer ownership evidence")
        return record

    def repair_intent(self, attempt):
        record = self.read(attempt, "repair.json", "repair", operation=attempt["operation"])
        if "repair_from" not in attempt and record is None and not self.exists(attempt, "repair.json"):
            return None
        if (record is None or not valid_identifier(record.get("previous")) or record["previous"] == attempt["operation"]
                or record["previous"] != attempt.get("repair_from")
                or record.get("destination") != str(self.result_dir(attempt))
                or "result_identity" not in record or "sources" not in record
                or record["result_identity"] is not None and not owned_files.valid_identity(record["result_identity"])):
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

    def _existing_destination(self, name, result_dir):
        if result_dir is not None:
            destination = self.locations["results"] / result_dir
            if owned_files.exists(destination):
                return destination
        work = self.locations["work"] / task_directory(name)
        return work if owned_files.exists(work) else None

    @observation_cache.observation()
    def current(self, name, result_dir):
        if self.owner is None:
            if destination := self._existing_destination(name, result_dir):
                raise WorkflowError(f"Unowned existing Task destination: {destination}")
            return None
        with self._selected_attempt(name, result_dir) as attempt:
            if attempt is not None:
                return attempt
        if (self._existing_destination(name, result_dir) is not None
                or owned_files.exists(self._task_dir(name)) and not self.unselected_initialization(name)):
            raise WorkflowError(f"Missing ownership/attempt evidence for Task {name!r}; existing files are not adopted")
        return None

    @observation_cache.observation()
    def recorded_current(self, name):
        with self._selected_attempt(name, _RECORDED_DESTINATION) as attempt:
            return attempt

    @contextmanager
    def _selected_attempt(self, name, result_dir):
        # Selection is published independently of the attempt lock.
        recorded = result_dir is _RECORDED_DESTINATION
        with owned_files.stable_json(self._task_dir(name) / "current.json") as current:
            if current is None and not recorded:
                yield None
                return
            if (not _matches(current, "current", owner=self.owner["owner"], task=name)
                    or not valid_identifier(current.get("attempt"))):
                if recorded:
                    raise WorkflowError(f"Missing selected producer attempt for Task {name!r}")
                raise WorkflowError(f"Invalid current-attempt evidence for Task {name!r}")
            with self.records(current).access(verify_attempt_files=True):
                attempt = self.read(current, "attempt.json", "attempt")
                if attempt is None or not valid_attempt(attempt):
                    if recorded:
                        raise WorkflowError(f"Malformed selected attempt for Task {name!r}")
                    raise WorkflowError(f"Missing, malformed or unsupported managed attempt for Task {name!r}; "
                                        "existing data is not adopted")
                if not recorded and attempt["result_dir"] != result_dir:
                    raise WorkflowError(f"Recorded Task results location changed for {name!r}")
                ready = self.read(attempt, "ready.json", "ready")
                if ready is not None:
                    self._workspace_identity(attempt, ready)
                yield attempt

    def unselected_initialization(self, name):
        """Recognize abandoned owned plans, never completed work or submissions."""
        task_dir = self._task_dir(name)
        if owned_files.exists(task_dir / "current.json") or owned_files.exists(self.locations["work"] / task_directory(name)):
            return False
        if owned_files.initialization_entries(task_dir) != {"attempts"}:
            return False
        attempts = attempt_records.attempt_ids(task_dir)
        if not attempts or any(not valid_identifier(value) for value in attempts):
            return False
        for attempt_id in attempts:
            attempt = self.read({"task": name, "attempt": attempt_id}, "attempt.json", "attempt")
            if (attempt is None or not valid_attempt(attempt)
                    or attempt["result_dir"] is not None and owned_files.exists(self.result_dir(attempt))):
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
                or not external_files.valid(record.get("inputs"), self.input_paths(attempt))):
            raise WorkflowError("Missing or malformed input preparation baseline")
        return record

    def recorded_task_names(self):
        if self.owner is None:
            return []
        root = self.root / "owners" / self.owner["owner"] / "tasks"
        if not owned_files.exists(root):
            return []
        with owned_files.directory(root) as directory:
            recorded_names = sorted(map(task_from_directory, os.listdir(directory)))
        if any(not valid_task_name(name) for name in recorded_names):
            raise WorkflowError("Malformed recorded Task name")
        return recorded_names

    def recorded_tasks(self, *, names=None):
        recorded = (name for name in self.recorded_task_names() if names is None or name in names)
        return [attempt for _, attempt in self.iter_current_attempts(recorded)]

    def iter_current_attempts(self, recorded_names):
        """Yield name and attempt for recorded Task directories, skipping abandoned plans."""
        for name in recorded_names:
            if not self.unselected_initialization(name):
                yield name, self.recorded_current(name)

    def recorded_attempts(self, *, names=None, current=None):
        return list(self.iter_recorded_attempts(names=names, current=current))

    def iter_recorded_attempts(self, *, names=None, current=None):
        """Enumerate history, reusing current attempts supplied by this inspection."""
        recorded = current if current is not None else (a["task"] for a in self.recorded_tasks(names=names))
        for name in recorded:
            identifiers = attempt_records.attempt_ids(self._task_dir(name))
            selected = current[name] if current is not None else None
            if selected is not None and selected["attempt"] not in identifiers:
                raise WorkflowError(f"Missing selected attempt in recorded history for Task {name!r}")
            for attempt_id in identifiers:
                if not valid_identifier(attempt_id):
                    raise WorkflowError("Malformed recorded Task attempt")
                if selected is not None and attempt_id == selected["attempt"]:
                    yield selected
                    continue
                attempt = self.read({"task": name, "attempt": attempt_id}, "attempt.json", "attempt")
                if attempt is None or not valid_attempt(attempt):
                    raise WorkflowError("Missing or malformed recorded Task attempt")
                yield attempt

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
                          for name, destination in owners.items() if destination is not None), key=lambda item: item[0].parts)
        for (previous_path, previous), (path, name) in zip(ordered, ordered[1:]):
            if _overlap(path, previous_path):
                raise ResultOwnershipConflict(f"Results directory ownership conflict: Task {name!r} at {path} "
                                              f"overlaps Task {previous!r} at {previous_path}")

    @contextmanager
    def observing_producer(self, attempt, name):
        """Keep the selected producer locked for short reads of its own records."""
        with self._selected_attempt(name, _RECORDED_DESTINATION) as producer:
            yield self._bound_producer(attempt, name, producer)

    def producer_attempt(self, attempt, name):
        return self._bound_producer(attempt, name, self.recorded_current(name))

    def _bound_producer(self, attempt, name, producer):
        if producer["attempt"] != attempt["producers"][name]:
            raise WorkflowError(f"Expected producer {name} attempt {attempt['producers'][name]} changed; a fresh consumer attempt is required")
        return producer

    def retained_path(self, attempt, reference):
        producer, output = self.retained_output(attempt, reference)
        return self.result_dir(producer) / producer["structure"]["retained"][output]["path"]

    def retained_output(self, attempt, reference, *, history=None):
        """Resolve through the reader's exact bindings, optionally including old mappings."""
        reader = attempt
        while True:
            name = reference["task"]
            if history is None:
                attempt = self.producer_attempt(attempt, name)
            else:
                attempt = history.get((name, attempt["producers"][name]))
                if attempt is None:
                    raise WorkflowError(f"Missing recorded producer attempt for {name}")
            if reader["producers"].get(attempt["task"]) != attempt["attempt"]:
                raise WorkflowError("Exposed producer no longer matches the reader's bound attempt")
            structure = attempt["structure"]
            source = structure["retained"].get(reference["output"])
            if source is None:
                raise WorkflowError("Producer does not declare the selected retained output")
            if not is_composite(structure):
                return attempt, reference["output"]
            reference = source

    def input_paths(self, attempt):
        structure = attempt["structure"]
        return [*external_files.external_paths(structure),
                *(str(self.retained_path(attempt, ref)) for ref in structure["inputs"] if isinstance(ref, dict))]

    @observation_cache.observation()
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
            selected = owned_files.read_json(self._task_dir(producer["task"]) / "current.json")
            if (not _matches(selected, "current", **self.identity(producer))
                    or self.records(producer).version() != version
                    or self._input_metadata(producer, include_logical=False, allow_cleaned=True) != observed):
                return False
        return True

    def _require_producer_completion(self, attempt):
        # Consumers depend on the producer attempt and its retained output. The
        # producer's original representation need not still be selected.
        observed = self._check_inputs(attempt, check_producers=False, include_logical=False, allow_cleaned=True)
        if not self.completed_results(attempt) or not self.compaction_succeeded(attempt):
            raise WorkflowError(f"Expected producer {attempt['task']} attempt {attempt['attempt']} lacks checked Completion or required record compaction")
        return observed

    def observe_inputs(self, attempt, *, include_logical=True, allow_cleaned=False):
        self.require_producers(attempt)
        return self._input_metadata(attempt, include_logical=include_logical, allow_cleaned=allow_cleaned)

    def _input_metadata(self, attempt, *, include_logical, allow_cleaned):
        references = attempt["structure"]["inputs"]
        observed = external_files.observe(external_files.external_paths(attempt["structure"], include_logical=include_logical), self.locations)
        for reference in references:
            if not isinstance(reference, dict):
                continue
            producer, output = self.retained_output(attempt, reference)
            relative = producer["structure"]["retained"][output]["path"]
            path = self.result_dir(producer) / relative
            if (allow_cleaned and "/" in producer["task"] and not owned_files.exists(path)
                    and (self.exists(attempt, "completion.json") or self.repair_intent(attempt) is not None)):
                # Check the reader's baseline against the producer's installed
                # metadata. Never use the baseline itself as proof of removal.
                manifest = self.completion_manifest(producer)
                cleanup = output_cleanup.InstallationCleanup(self, producer, manifest)
                if relative not in cleanup.removed():
                    raise WorkflowError(f"Missing retained output without confirmed cleanup: {path}")
                metadata = manifest["outputs"][relative]
            else:
                metadata = owned_files.metadata(path.parent, [path.name])[path.name]
            observed[str(path)] = {"resolved": str(path), **metadata}
        return observed

    def check_inputs(self, attempt, *, include_logical=True, allow_cleaned=False):
        self._check_inputs(attempt, check_producers=True, include_logical=include_logical, allow_cleaned=allow_cleaned)

    def _check_inputs(self, attempt, *, check_producers, include_logical=True, allow_cleaned=False):
        baseline = None
        try:
            baseline = self.input_baseline(attempt)
            if check_producers:
                self.require_producers(attempt)
            observed = self._input_metadata(attempt, include_logical=include_logical, allow_cleaned=allow_cleaned)
        except (WorkflowError, OSError) as error:
            if isinstance(error, OSError) and not check_producers:
                # Let the caller classify I/O errors from nested producer checks.
                raise
            problem = "Cannot check External inputs"
            if isinstance(error, InspectionBlocker) and error.code == "input_unavailable":
                problem = "External inputs unavailable"
            message = f"{problem} after preparation for Task {attempt['task']}.\n{error}"
            if check_producers:
                message += "\nResolve the cause, then preview the plan with gwflow run --dry-run --details."
            if baseline is None or isinstance(error, OSError):
                # Unreadable baselines and raw I/O errors retain validation_failed in status.
                raise WorkflowError(message) from error
            raise InspectionBlocker("input_unavailable", message) from error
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

    @attempt_records.observing
    def checked_target(self, attempt, local, *, check_files=True):
        record = self.read(attempt, f"executions/{attempt['executions'][local]}/success.json", "target-success",
                           execution=attempt["executions"][local], target=local)
        paths = attempt["structure"]["targets"][local]["outputs"]
        if (record is None or not valid_metadata(record.get("outputs"), paths)
                or record.get("dependencies") != self.execution(attempt, local)["dependencies"]):
            raise WorkflowError(f"Target {local!r} lacks checked success evidence")
        if check_files:
            self._check_work(attempt, local, record["outputs"])
        return record

    def _check_work(self, attempt, local, outputs):
        try:
            current = owned_files.metadata(self.execution_dir(attempt, local) / "committed", outputs)
        except OSError as error:
            raise WorkflowError(f"Cannot check work for target {local!r}: {error}") from error
        if current != outputs:
            raise WorkflowError(f"Target {local!r} work metadata changed")

    @attempt_records.observing
    def _target_output_metadata(self, attempt, targets):
        return {local: self.checked_target(attempt, local, check_files=False)["outputs"] for local in targets}

    @observation_cache.observation()
    def check_targets(self, attempt, targets):
        # Writers wait while the records are read, but not for the files, which can be many.
        if targets:
            for local, outputs in self._target_output_metadata(attempt, targets).items():
                self._check_work(attempt, local, outputs)

    @attempt_records.observing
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
        if completion is None or not valid_metadata(completion.get("outputs"), paths):
            return ["Completion has no valid retained metadata"]
        cleaned = {}
        if "/" in attempt["task"] and self.exists(attempt, "output-cleanup.json"):
            cleaned = output_cleanup.InstallationCleanup(self, attempt, self.completion_manifest(attempt)).files
        changes = []
        for relative in paths:
            path = self.result_dir(attempt) / relative
            try:
                if not owned_files.exists(path):
                    if cleaned.get(relative, {}).get("state") == "removed":
                        changes.append(f"restore cleaned output: {path}")
                    else:
                        changes.append(f"missing retained output: {path}")
                    continue
                observed = owned_files.metadata(self.result_dir(attempt), [relative])[relative]
                previous = completion["outputs"][relative]
                fields = [f"{key}: {previous[key]} -> {value}" for key, value in observed.items() if previous[key] != value]
                if fields:
                    changes.append(f"retained metadata changed: {path} ({', '.join(fields)})")
            except (WorkflowError, OSError) as error:
                changes.append(f"retained output unavailable: {path}: {error}")
        return changes

    @observation_cache.observation()
    def completed(self, attempt):
        self.check_inputs(attempt, include_logical=False, allow_cleaned=True)
        return self.completed_results(attempt)

    def completed_results(self, attempt):
        """Check Completion evidence and retained results independently of input validity."""
        # A producer mutation must invalidate dependent Completion even when
        # this attempt's own evidence is unchanged. Never nest attempt locks.
        with self.records(attempt).access():
            key = (self, json.dumps(attempt, sort_keys=True), self.records(attempt).version())
            return observation_cache.reuse("completion", key, lambda: self._completion_records(attempt))

    def _completion_records(self, attempt):
        if is_composite(attempt["structure"]):
            return self.read(attempt, "completion.json", "completion", operation=attempt["operation"],
                             fingerprint=attempt["fingerprint"], producers=attempt["producers"]) is not None
        manifest = self.completion_manifest(attempt)
        if manifest is None or not owned_files.same_directory(
                manifest["staged_identity"], owned_files.identity(self.result_dir(attempt))):
            return False
        expected = manifest["outputs"]
        if "/" in attempt["task"]:
            removed = output_cleanup.InstallationCleanup(self, attempt, manifest).removed()
            expected = {name: metadata for name, metadata in expected.items() if name not in removed}
            if "files" in manifest and any(output_cleanup.identity(self.result_dir(attempt) / path) != manifest["files"][path]
                                           for path in expected):
                return False
        return owned_files.metadata(self.result_dir(attempt), expected) == expected

    @attempt_records.observing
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
                or not valid_metadata(completion.get("outputs"), destinations)):
            return None
        sources = self.source_evidence(attempt)
        if (manifest.get("sources") != sources
                or manifest.get("retained") != attempt["structure"]["retained"]
                or manifest.get("destination") != str(self.result_dir(attempt))
                or not owned_files.valid_identity(manifest.get("staged_identity"))):
            return None
        if "files" in manifest and not output_cleanup.valid_files(manifest):
            return None
        return manifest

    def check_compaction_obligation(self, attempt):
        if self.read(attempt, "compaction.json", "compaction", operation=attempt["operation"]) is None:
            raise WorkflowError("Missing or malformed record compaction obligation")

    def compaction_succeeded(self, attempt, intent=None):
        with self.records(attempt).access() as state:
            self.check_compaction_obligation(attempt)
            selected = submission_records.read_intent(self, attempt, "gwflow_complete")
            if selected is None or intent is not None and intent != selected:
                return False
            outcome = self.read(attempt, f"admissions/{selected['admission']}/outcome.json", "job-outcome",
                                **submission_records.identity(selected), operation=attempt["operation"])
            return (state.document["phase"] == "compacted" and outcome is not None
                    and outcome.get("state") == "complete" and outcome.get("compaction") is True
                    and submission_records.slurm_completion_failure(self, attempt, selected) is None)

    def execution_ready(self, attempt):
        """Checked results alone cannot satisfy unfinished completion work."""
        return self.completed(attempt) and self.compaction_succeeded(attempt)

    def compact(self, attempt, intent):
        """Publish completion-job success only after required record conversion."""

        def validate():
            self.validate_roots()
            if (self.current(attempt["task"], attempt["result_dir"]) != attempt
                    or submission_records.read_intent(self, attempt, "gwflow_complete") != intent):
                raise WorkflowError("Current attempt, operation or completion admission changed before compaction")
            if not self._completion_records(attempt):
                raise WorkflowError("Record compaction requires checked Completion")
            self.check_compaction_obligation(attempt)

        # Producer observations happen before the exclusive local lock.
        if not self.completed(attempt):
            raise WorkflowError("Record compaction requires checked Completion")
        name = f"admissions/{intent['admission']}/outcome.json"
        fields = {**submission_records.identity(intent), "operation": attempt["operation"]}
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
        output_cleanup.check_replacement(self, attempt)
        destination = self.result_dir(attempt)
        if destination is None or not owned_files.exists(destination):
            return None
        if self.read(attempt, "ready.json", "ready") is None:
            expected = self.initialization(attempt)["result_identity"]
            if not owned_files.same_directory(expected, owned_files.identity(destination)):
                raise WorkflowError(f"Previous results ownership changed during initialization: {destination}")
            return expected
        if not self.exists(attempt, "completion.json"):
            transfer = self.transfer_ownership(attempt)
            if transfer is not None and any(owned_files.same_directory(owned_files.identity(destination), identity)
                                            for identity in (transfer["staged_identity"], transfer["replaces"])):
                return owned_files.identity(destination)
            repair = self.repair_intent(attempt)
            if repair is not None and owned_files.same_directory(repair["result_identity"], owned_files.identity(destination)):
                return repair["result_identity"]
        manifest = self.read(attempt, "manifest.json", "manifest", operation=attempt["operation"])
        if (manifest is None or manifest.get("destination") != str(destination)
                or manifest.get("retained") != attempt["structure"]["retained"]
                or not valid_metadata(manifest.get("outputs"), [item["path"] for item in attempt["structure"]["retained"].values()])
                or not isinstance(manifest.get("sources"), dict) or manifest["sources"].keys() != attempt["executions"].keys()
                or any(not isinstance(source, dict) or source.get("execution") != attempt["executions"][local]
                       or not valid_metadata(source.get("outputs"), attempt["structure"]["targets"][local]["outputs"])
                       for local, source in manifest["sources"].items())
                or not owned_files.same_directory(manifest.get("staged_identity"), owned_files.identity(destination))):
            raise WorkflowError(f"Cannot establish ownership of previous results: {destination}")
        return manifest["staged_identity"]

    def initialization(self, attempt):
        record = self.read(attempt, "initialization.json", "initialization")
        if (record is None or not {"previous", "result_identity", "destination"} <= record.keys()
                or record["destination"] != self._recorded_destination(attempt)
                or attempt["result_dir"] is None and record["result_identity"] is not None
                or record.get("previous") is not None and not valid_identifier(record["previous"])
                or record.get("result_identity") is not None and
                not owned_files.valid_identity(record["result_identity"])):
            raise WorkflowError("Missing or malformed Task initialization evidence")
        return record

    def initialization_previous(self, attempt):
        previous = self.initialization(attempt)["previous"]
        if previous is None:
            return None
        record = self.read({"task": attempt["task"], "attempt": previous}, "attempt.json", "attempt")
        if record is None or not valid_attempt(record):
            raise WorkflowError("Missing previous-attempt evidence for initialization")
        return record

    def replacement_attempts(self, attempt):
        """Include predecessors until the selected initialization has finished."""
        checked = set()
        while attempt is not None:
            if attempt["attempt"] in checked:
                raise WorkflowError("Cyclic previous-attempt initialization evidence")
            checked.add(attempt["attempt"])
            yield attempt
            if self.read(attempt, "ready.json", "ready") is not None:
                break
            attempt = self.initialization_previous(attempt)

    def finish_initialization(self, attempt, check_result_removal):
        record = self.initialization(attempt)
        if record["result_identity"] is not None:
            check_result_removal(attempt)
        # Scheduler queries can take time. Verify current filesystem evidence
        # and inputs after the query, immediately before installing or removing work.
        self.validate_roots()
        if record["previous"] is not None or record["result_identity"] is not None:
            self.validate_result_ownership({attempt["task"]: attempt["result_dir"]})
        if self.initialization(attempt) != record:
            raise WorkflowError("Task initialization evidence changed before result removal")
        if self.current(attempt["task"], attempt["result_dir"]) != attempt:
            raise WorkflowError("Task selection changed during initialization")
        if self.read(attempt, "ready.json", "ready") is not None:
            return attempt
        if self.exists(attempt, "admissions"):
            raise WorkflowError("Unready Task has submission evidence; initialization cannot remove results")
        external_files.check_fresh_inputs(attempt["structure"], self.locations, refresh=True)
        self.validate_roots(required=("work", "results", "staging"))
        destination = self.result_dir(attempt)
        if destination is not None and owned_files.exists(destination):
            if record["result_identity"] is None:
                raise WorkflowError("Unexpected unowned results appeared during initialization")
            output_cleanup.check_replacement(self, attempt)
            owned_files.remove_directory(destination, record["result_identity"])
        owned_files.mkdir(self.workspace(attempt))
        # These initial records belong to one unready attempt. Keep the
        # directory and lock through the last publication of readiness.
        with self.records(attempt).access(write=True):
            for local in ordered_targets(attempt["structure"]):
                self.write_execution(attempt, local, attempt["commands"][local], tracking=attempt["command_tracking"])
            self.publish(attempt, "compaction.json", "compaction", operation=attempt["operation"])
            self.publish(attempt, "ready.json", "ready", workspace=str(self.workspace(attempt)),
                         workspace_identity=owned_files.identity(self.workspace(attempt)))
        return attempt

    def select_fresh_attempt(self, observation, result_dir, *, tracking, managed_tmpdir, producers):
        self.validate_roots()
        if observation.attempt is not None:
            self.validate_result_ownership({observation.name: result_dir})
        if self.current(observation.name, result_dir) != observation.attempt:
            raise WorkflowError("Task selection changed before initialization")
        attempt_id, operation, preparation = uuid4().hex, uuid4().hex, uuid4().hex
        executions = {local: uuid4().hex for local in ordered_targets(observation.structure)}
        jobs = {local: execution_job_name(observation.name, local, execution) for local, execution in executions.items()}
        jobs["gwflow_prepare"] = execution_job_name(observation.name, "gwflow_prepare", preparation)
        jobs["gwflow_complete"] = execution_job_name(observation.name, "gwflow_complete", operation)
        fingerprint = definition_fingerprint(observation.structure, observation.commands, tracking)
        attempt = _record("attempt", owner=self.owner["owner"], task=observation.name, attempt=attempt_id,
                          operation=operation, preparation=preparation, executions=executions, jobs=jobs, result_dir=result_dir,
                          structure=observation.structure, commands=observation.commands, producers=producers,
                          command_tracking=bool(tracking), fingerprint=fingerprint, managed_tmpdir=managed_tmpdir)
        self.allocate_attempt(attempt)
        self.publish(attempt, "initialization.json", "initialization", destination=self._recorded_destination(attempt),
                     previous=observation.attempt["attempt"] if observation.attempt else None,
                     result_identity=observation.removal)
        external_files.check_representation_files(observation.structure, self.locations, refresh=True)
        owned_files.publish(self._task_dir(observation.name) / "current.json",
                       _record("current", **self.identity(attempt)))
        return attempt

    def recorded_scheduler_directory(self, *, default=None):
        if self.owner is None:
            return default
        path = self.root / "scheduler.json"
        record = owned_files.read_json(path)
        if record is None and not owned_files.exists(path):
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
                owned_files.publish(self.root / "scheduler.json", _record("scheduler", owner=self.owner["owner"],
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
            with owned_files.directory(allocation.parent, create=True) as parent:
                os.mkdir(allocation.name, dir_fd=parent)
                owned_files.sync_directory(parent)
            identity = owned_files.identity(allocation)
            with owned_files.directory(allocation) as source:
                if not owned_files.same_directory({"inode": os.fstat(source).st_ino}, identity):
                    raise WorkflowError("Managed storage allocation changed during initialization")
                owned_files.publish(allocation / "owner.json", owner, replace=False, parent_directory=nullcontext(source))
                if not owned_files.same_directory(owned_files.identity(allocation), identity):
                    raise WorkflowError("Managed storage allocation changed during initialization")
                with owned_files.directory(self.root, create=True) as destination:
                    if os.listdir(destination):
                        raise WorkflowError("Managed storage appeared during initialization; existing files are not adopted")
                    # A no-clobber link exposes only the complete, synchronized file.
                    os.link("owner.json", "owner.json", src_dir_fd=source, dst_dir_fd=destination,
                            follow_symlinks=False)
                    if not owned_files.same_directory({"inode": os.fstat(destination).st_ino}, owned_files.identity(self.root)):
                        raise WorkflowError("Managed storage directory changed during initialization")
                    owned_files.sync_directory(destination)
            self.owner = owner
            owned_files.remove_directory(allocation, identity)
            for path in self.locations.values():
                owned_files.mkdir(path)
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
        with owned_files.directory(allocation.parent, create=True) as parent:
            os.mkdir(allocation.name, dir_fd=parent)
            owned_files.sync_directory(parent)
        identity = owned_files.identity(allocation)
        staged_task = allocation / "tasks" / task_dir.name
        records = attempt_records.AttemptRecords(staged_task, attempt)
        records.initialize()
        records.publish("attempt.json", attempt)
        if owned_files.exists(task_dir):
            owned_files.commit_directory(staged_task / "attempts" / attempt["attempt"],
                                    task_dir / "attempts" / attempt["attempt"])
        else:
            # Installing the first Task must not expose an empty Task directory.
            owned_files.commit_directory(staged_task, task_dir)
        owned_files.remove_directory(allocation, identity)
