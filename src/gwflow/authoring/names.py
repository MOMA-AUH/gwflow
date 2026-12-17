"""Qualified Task identities and their filename-safe representations."""

from gwf.utils import is_valid_name


def valid_task_name(name):
    return isinstance(name, str) and all(map(is_valid_name, name.split("/")))


def is_child_name(name):
    return "/" in name


def task_directory(name):
    # Keep one directory per Task. A plus is never valid in a local name.
    return name.replace("/", "+")


def task_from_directory(entry):
    return entry.replace("+", "/")


def _job_prefix(task):
    if is_child_name(task):
        # Length prefixes distinguish dots, double underscores and arbitrary
        # local names from separators, including the final job separator.
        task = "child_" + "_".join(f"{len(part)}_{part}" for part in task.split("/"))
    return task + "__"


def public_job_name(task, local):
    return _job_prefix(task) + local


def local_job_name(task, public):
    return public.removeprefix(_job_prefix(task))
