"""Publish fixture evidence at real read/CLI planning boundaries."""

import json
import os
from pathlib import Path
import stat
import sys

from click.testing import CliRunner
from gwflow.cli import main

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from record_fixtures import write_record, remove_record


scenario = json.loads(Path(sys.argv[1]).read_text())
actions = scenario["actions"]
results = []
invocation = 0


def fault(frame, event, arg):
    if event != "return":
        return
    module, name = frame.f_globals.get("__name__"), frame.f_code.co_name
    boundary = None
    if module == "gwflow.planning.inspection" and name == "plan_workflow":
        boundary = "planned"
    elif module == "gwflow.attempts.store" and name == "require_producers":
        boundary = "producer_validation_return:" + frame.f_locals["attempt"]["task"]
    elif module == "gwflow.inputs.image_cache" and name == "_readable" and arg is None:
        boundary = "image:" + str(frame.f_locals["path"])
    elif module == "gwflow.storage.owned_files" and name == "read_json" and arg is None:
        boundary = "missing:" + str(frame.f_locals["path"])
    elif module == "gwflow.attempts.records" and frame.f_code.co_qualname == "AttemptRecords.read":
        records = frame.f_locals["self"]
        boundary = ("missing:" if arg is None else "") + str(records._root / frame.f_locals["name"])
    elif module == "gwflow.storage.owned_files" and name == "metadata" and arg:
        boundary = "metadata:" + str(Path(frame.f_locals["root"]) / next(iter(arg)))
    elif module == "json" and name == "load":
        try:
            boundary = os.readlink(f"/proc/self/fd/{frame.f_locals['fp'].fileno()}")
        except (OSError, ValueError, AttributeError):
            return
    apply_actions(boundary, frame)


def apply_actions(boundary, frame=None):
    for action in list(actions):
        if action["pass"] != invocation or action["after"] != boundary:
            continue
        if "while_validating" in action:
            caller = frame
            while caller is not None:
                if (caller.f_globals.get("__name__") == "gwflow.attempts.store"
                        and caller.f_code.co_name == "require_producers"
                        and caller.f_locals["attempt"]["task"] == action["while_validating"]):
                    break
                caller = caller.f_back
            if caller is None:
                continue
        actions.remove(action)
        for path, value in action.get("write", {}).items():
            destination = Path(path)
            if any((root / "record-state.json").is_file() for root in destination.parents):
                write_record(destination, value)
            else:
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_text(json.dumps(value))
        for path in action.get("remove", []):
            destination = Path(path)
            if any((root / "record-state.json").is_file() for root in destination.parents):
                remove_record(destination)
            else:
                destination.unlink()
        for source, destination in action.get("rename", {}).items():
            Path(source).rename(destination)
        for parent in action.get("replace_parent", []):
            path = Path(parent)
            saved = path.with_name("displaced")
            path.rename(saved)
            path.mkdir()
            for child in saved.iterdir():
                if "restore" not in action or child.name in action["restore"]:
                    child.rename(path / child.name)
        for path, target in action.get("symlink", {}).items():
            Path(path).symlink_to(target)
        if action.get("interrupt"):
            raise KeyboardInterrupt
        if action.get("error"):
            raise RuntimeError("Injected observation failure")


original_replace = os.replace


def replace(source, destination, **kwargs):
    original_replace(source, destination, **kwargs)
    apply_actions("published:" + str(destination))
    if destination == "record-state.json" and "dst_dir_fd" in kwargs:
        root = Path(os.readlink(f"/proc/self/fd/{kwargs['dst_dir_fd']}"))
        if (root / "ready.json").is_file():
            apply_actions("published:ready:record-state.json")


os.replace = replace


def directory_descriptors():
    count = 0
    for value in os.listdir("/proc/self/fd"):
        try:
            count += stat.S_ISDIR(os.fstat(int(value)).st_mode)
        except OSError:
            pass
    return count


for invocation, arguments in enumerate(scenario["commands"]):
    before = directory_descriptors()
    sys.setprofile(fault)
    try:
        result = CliRunner().invoke(main, arguments)
        results.append({"exit_code": result.exit_code, "output": result.output,
                        "directories_before": before, "directories_after": directory_descriptors()})
    finally:
        sys.setprofile(None)
print(json.dumps({"results": results, "unreached_actions": actions}))
