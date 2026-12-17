"""Logical Task declarations, independent of execution and storage paths."""

import re
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from functools import wraps
from inspect import getfile
from pathlib import Path, PurePosixPath
from sys import _getframe
from types import MappingProxyType

import click
from gwf import Target as GwfTarget
from gwf import Workflow as GwfWorkflow
from gwf.core import Context
from gwf.exceptions import WorkflowError
from gwf.utils import is_valid_name

from gwflow.authoring.managed_context import ManagedContext
from gwflow.inputs.image_references import reference
from gwflow.inputs.logical import LogicalInput
from gwflow.storage.relative_paths import relative_path, validate_destinations


def _require_name(name, kind):
    if not isinstance(name, str) or not is_valid_name(name):
        raise WorkflowError(f"Invalid {kind} name: {name!r}")


@dataclass(frozen=True)
class TargetOutput:
    target: object
    filename: str


@dataclass(frozen=True)
class RetainedOutput:
    workflow: object
    task_name: str
    name: str

    def __deepcopy__(self, memo):
        # Only a snapshot of the issuing composite rebinds its child handles.
        # References crossing into that snapshot still belong to the caller.
        if id(self.workflow) in memo:
            return RetainedOutput(memo[id(self.workflow)], self.task_name, self.name)
        return self


@dataclass(frozen=True)
class TaskHandle:
    outputs: Mapping


@dataclass(eq=False)
class TaskTarget:
    name: str
    inputs: list
    outputs: list
    options: dict
    image: str | None = None
    stage_as: dict = field(default_factory=dict)
    executor: object = None
    group: str | None = None
    spec: object = ""

    def output(self, filename):
        filename = relative_path(filename)
        if filename not in self.outputs:
            raise WorkflowError(f"Undeclared output {filename!r} on target {self.name!r}")
        return TargetOutput(self, filename)

    def __lshift__(self, command):
        self.spec = command
        return self


class Task:
    """A reusable definition with explicit inputs and named retained outputs."""

    def __init__(self, inputs, *, defaults=None, executor=None):
        self.inputs = list(inputs)
        self.defaults = dict(defaults or {})
        self.executor = executor
        self.targets = {}
        self.retained = {}
        self._factory = None
        self._logical_inputs = {}

    def logical_input(self, name, *, identity, files, metadata):
        """Declare an external logical input and return its target/descriptor binding."""
        value = LogicalInput(name, identity=identity, files=files, metadata=metadata)
        if name in self._logical_inputs:
            raise WorkflowError(f"Duplicate logical input name {name!r} in Task")
        self._logical_inputs[name] = value
        return value

    def target(self, name, inputs, outputs, *, image=None, stage_as=None, executor=None, group=None, **options):
        _require_name(name, "local target")
        if name.startswith("gwflow_"):
            raise WorkflowError(f"Local target name {name!r} is reserved for bookkeeping")
        if name in self.targets:
            raise WorkflowError(f"Target {name!r} already exists in Task")
        if not isinstance(outputs, (list, tuple, set, frozenset)):
            raise WorkflowError("Target outputs must be an explicit finite list of regular files")
        outputs = [relative_path(path) for path in outputs]
        if not outputs:
            raise WorkflowError(f"Task has outputless inner target {name!r}")
        validate_destinations(outputs)
        if image is not None:
            image = reference(image)
        if stage_as is not None and not isinstance(stage_as, Mapping):
            raise WorkflowError("stage_as must be a mapping of staged paths to declared inputs")
        stage_as = dict(stage_as or {})
        if stage_as and image is None:
            raise WorkflowError("stage_as requires image= on the target")
        target = TaskTarget(name, list(inputs), outputs, {**self.defaults, **options},
                            image=image, stage_as=stage_as, executor=executor or self.executor, group=group)
        self.targets[name] = target
        return target

    def retain(self, name, *, source, path):
        if not isinstance(name, str) or not name:
            raise WorkflowError("A retained output needs a nonempty public name")
        if name in self.retained:
            raise WorkflowError(f"Duplicate retained output name {name!r}")
        if (not isinstance(source, TargetOutput) or source.target not in self.targets.values()
                or source.filename not in source.target.outputs):
            raise WorkflowError("Retained source must be a declared output of this Task")
        path = relative_path(path)
        validate_destinations([*(item[1] for item in self.retained.values()), path])
        self.retained[name] = (source, path)

    def _retained_path(self, name):
        return self.retained[name][1]

    def _apply_defaults(self, defaults):
        for target in self.targets.values():
            target.options = {**defaults, **target.options}


def task_template(factory):
    """Decorate a factory producing independent Task definitions."""
    @wraps(factory)
    def define(*args, **kwargs):
        task = factory(*args, **kwargs)
        if not isinstance(task, (Task, CompositeTask)):
            raise TypeError(f"Task factory {factory.__qualname__} must return a Task definition")
        task = deepcopy(task)
        task._factory = (factory.__module__ + "." + factory.__qualname__, factory.__name__)
        return task
    return define


@dataclass(frozen=True)
class TaskNaming:
    factory: str
    prefix: str
    key: str | None


def lifecycle_jobs(targets):
    """Public job names in preparation/computation/finishing order."""
    return ["gwflow_prepare", *targets, "gwflow_complete"]


def task_job_names(name, task):
    if isinstance(task, CompositeTask):
        return set()
    return {f"{name}__{local}" for local in lifecycle_jobs(task.targets)}


class _TaskContainer:
    """One namespace for sibling Tasks and their independent snapshots."""

    def _init_tasks(self):
        self._task_declarations = {}
        self._task_naming = {}
        self._result_dirs = {}
        self._claimed_result_dirs = set()
        self._result_dir_parents = set()
        self._public_job_names = set()

    def task(self, definition, *, key=None, alias=None, result_dir=None):
        task = definition
        if not isinstance(task, (Task, CompositeTask)):
            raise TypeError("workflow.task requires a Task definition from a decorated factory")
        if task._factory is None:
            raise WorkflowError("Task definition must come from a factory decorated with @task_template")
        factory, default_prefix = task._factory
        prefix = default_prefix if alias is None else alias
        if not isinstance(prefix, str) or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.]*", prefix) is None:
            kind = "factory prefix" if alias is None else "alias"
            raise WorkflowError(f"Invalid Task {kind}: {prefix!r}")
        if key is not None and (not isinstance(key, str) or re.fullmatch(r"[A-Za-z0-9_.]+", key) is None):
            raise WorkflowError(f"Invalid Task key: {key!r}")
        name = prefix if key is None else f"{prefix}__{key}"
        if name in self._task_declarations:
            previous = self._task_naming[name]
            raise WorkflowError(f"Task name {name!r} collides between {previous.factory} "
                                f"(prefix={previous.prefix!r}, key={previous.key!r}) and "
                                f"{factory} (prefix={prefix!r}, key={key!r})")
        result_dir = relative_path(name if result_dir is None else result_dir)
        # A composite contributes a prefix. Only its ordinary producers claim
        # destinations. Check them all before committing this registration.
        destinations = {name: result_dir}
        if isinstance(task, CompositeTask):
            if getattr(task, "targets", None):
                raise WorkflowError("A composite Task cannot define computation targets")
            for output, source in task.retained.items():
                task._validate_exposure(output, source)
            destinations = {f"{name}/{child}": f"{result_dir}/{path}"
                            for child, path in task._result_dirs.items()}
        paths = [PurePosixPath(path) for path in destinations.values()]
        for path in paths:
            if (path in self._claimed_result_dirs or path in self._result_dir_parents
                    or not self._claimed_result_dirs.isdisjoint(path.parents)):
                raise WorkflowError(f"Managed output destination collision: {path}")
        snapshot = deepcopy(task)
        names = task_job_names(name, snapshot)
        if (name in self._public_job_names or not names.isdisjoint(self._public_job_names)
                or any(job in self._task_declarations for job in names)):
            self._raise_job_name_collision(name, factory, names)
        if isinstance(self, Workflow):
            self._install_targets(name, snapshot)
        self._task_declarations[name] = snapshot
        self._task_naming[name] = TaskNaming(factory, prefix, key)
        self._result_dirs.update(destinations)
        self._claimed_result_dirs.update(paths)
        for path in paths:
            self._result_dir_parents.update(path.parents)
        self._public_job_names.update(names)
        return TaskHandle(MappingProxyType({key: RetainedOutput(self, name, key)
                                            for key in snapshot.retained}))

    def _raise_job_name_collision(self, name, factory, names):
        # On failure, report the first conflicting declaration in authoring order.
        for previous_name, previous in self._task_declarations.items():
            previous_names = task_job_names(previous_name, previous)
            if name in previous_names or previous_name in names:
                collision = name if name in previous_names else previous_name
                raise WorkflowError(f"Task/public job name {collision!r} collides between "
                                    f"Task {previous_name!r} ({self._task_naming[previous_name].factory}) "
                                    f"and Task {name!r} ({factory})")
            collisions = names & previous_names
            if collisions:
                raise WorkflowError(f"Public job name {sorted(collisions)[0]!r} collides between "
                                    f"Task {previous_name!r} ({self._task_naming[previous_name].factory}) "
                                    f"and Task {name!r} ({factory})")


class CompositeTask(_TaskContainer):
    """Connect child Tasks and expose a selection of their named outputs."""

    def __init__(self, inputs):
        self.inputs = list(inputs)
        self.retained = {}
        self._factory = None
        self._init_tasks()

    def retain(self, name, *, source):
        self._validate_exposure(name, source)
        if name in self.retained:
            raise WorkflowError(f"Duplicate retained output name {name!r}")
        self.retained[name] = source

    def _validate_exposure(self, name, source):
        if not isinstance(name, str) or not name:
            raise WorkflowError("A retained output needs a nonempty public name")
        if (not isinstance(source, RetainedOutput) or source.workflow is not self
                or source.task_name not in self._task_declarations
                or source.name not in self._task_declarations[source.task_name].retained):
            raise WorkflowError("Composite retained source must be a named output of an immediate child")

    def _retained_path(self, name):
        source = self.retained[name]
        return self._task_declarations[source.task_name]._retained_path(source.name)

    def _apply_defaults(self, defaults):
        for child in self._task_declarations.values():
            child._apply_defaults(defaults)


class Workflow(_TaskContainer, GwfWorkflow):
    """Register Task factories and select their managed storage locations."""

    def __init__(self, working_dir=None, defaults=None, executor=None, *,
                 completion_defaults=None, preparation_defaults=None, managed_tmpdir=True,
                 work_root="work", results_root="results", results_staging_root=None):
        cli = click.get_current_context(silent=True)
        context = cli.find_object(Context) if cli is not None else None
        if context is not None and not isinstance(context, ManagedContext):
            raise WorkflowError("Managed workflows require the dedicated executable; use gwflow instead of gwf.")
        if working_dir is None:
            working_dir = str(Path(getfile(_getframe(1))).resolve().parent)
        kwargs = {"working_dir": str(Path(working_dir).absolute()), "defaults": defaults or {}}
        if executor is not None:
            kwargs["executor"] = executor
        super().__init__(**kwargs)
        self.completion_defaults = dict(completion_defaults or {})
        self.preparation_defaults = dict(preparation_defaults or {})
        if type(managed_tmpdir) is not bool:
            raise WorkflowError("managed_tmpdir must be true or false")
        self.managed_tmpdir = managed_tmpdir
        self.work_root = work_root
        self.results_root = results_root
        self.results_staging_root = results_staging_root
        self._init_tasks()
        self.targets = {}

    def _add_target(self, target):
        raise WorkflowError("Every computation target in gwflow.Workflow must belong to a Task")

    def _task_at(self, qualified_name):
        task = self
        for local in qualified_name.split("/"):
            task = task._task_declarations[local]
        return task

    @property
    def _has_composites(self):
        return any(isinstance(task, CompositeTask) for task in self._task_declarations.values())

    def _install_targets(self, name, snapshot):
        snapshot._apply_defaults(self.defaults)
        if isinstance(snapshot, CompositeTask):
            return
        targets = {}
        for local, target in snapshot.targets.items():
            targets[f"{name}__{local}"] = GwfTarget(
                name=f"{name}__{local}", inputs=[], outputs=[], options=target.options,
                working_dir=self.working_dir, group=target.group,
            )
        for local in lifecycle_jobs([]):
            targets[f"{name}__{local}"] = GwfTarget(
                name=f"{name}__{local}", inputs=[], outputs=[], options={},
                working_dir=self.working_dir,
            )
        self.targets.update(targets)
