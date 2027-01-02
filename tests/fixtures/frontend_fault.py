"""Interrupt a real CLI at initialization filesystem boundaries."""

import ctypes
import os
import errno
import json
from pathlib import Path
import sys
import time

from gwflow.cli import main
from gwflow.storage import owned_files
from gwflow.attempts.store import Store


work, phase, task = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
sys.argv = ["gwflow", *sys.argv[4:]]
original_replace, original_unlink, original_rename, original_rmdir = os.replace, os.unlink, os.rename, os.rmdir
original_link = os.link
original_mkdir = os.mkdir
original_open, original_fsync = os.open, os.fsync
recovery_writes = 0


def directory(kwargs, key):
    return Path(os.readlink(f"/proc/self/fd/{kwargs[key]}")) if kwargs.get(key) is not None else None


def gate(name):
    (work / (name + "-held")).touch()
    deadline = time.monotonic() + 20
    while not (work / (name + "-release")).exists():
        if time.monotonic() > deadline:
            os._exit(98)
        time.sleep(0.025)


def bootstrap_fault(boundary):
    if phase == "bootstrap_" + boundary + "_interrupt":
        print("Injected interruption during managed storage initialization", file=sys.stderr, flush=True)
        os._exit(129)
    if phase == "bootstrap_" + boundary + "_error":
        raise OSError(errno.ENOSPC, "injected bootstrap storage full")


def open_file(path, flags, *args, **kwargs):
    parent = directory(kwargs, "dir_fd")
    pending_owner = (parent is not None and parent.name.startswith(".gwflow-bootstrap-")
                     and str(path).startswith(".pending-"))
    if pending_owner:
        bootstrap_fault("before_temporary")
    result = original_open(path, flags, *args, **kwargs)
    if pending_owner:
        bootstrap_fault("temporary")
    return result


def fsync(fd):
    path = Path(os.readlink(f"/proc/self/fd/{fd}"))
    if phase == "output_after_rename" and path == work / "results" / task:
        os._exit(132)
    if phase == "gate_private_sync" and path.name.startswith(".gwflow-clean-"):
        gate("output")
    if path.parent.name.startswith(".gwflow-bootstrap-") and path.name.startswith(".pending-"):
        bootstrap_fault("temporary_sync")
    if path == work / ".gwf/gwflow" and (path / "owner.json").exists():
        bootstrap_fault("installed_sync")
    return original_fsync(fd)


def replace(source, destination, **kwargs):
    global recovery_writes
    parent = directory(kwargs, "dst_dir_fd")
    if destination == "owner.json":
        bootstrap_fault("owner")
    selected = parent is not None and f"/tasks/{task.replace('/', '+')}/" in str(parent) + "/"
    if selected and destination == "gwflow_prepare-intent.json" and phase == "before_submission_selection":
        raise OSError("injected submission selection failure")
    if selected and destination == "attempt.json" and phase == "before_attempt_record":
        os._exit(120)
    if selected and destination == "ready.json" and phase == "before_ready":
        os._exit(121)
    if selected and destination == "recovery.json":
        recovery_writes += 1
        if phase == "recovery_second_write_error" and recovery_writes == 2:
            raise OSError("injected recovery publication failure")
    if selected and destination == "initialization.json" and phase == "before_initialization_intent":
        os._exit(91)
    if selected and destination == "current.json" and phase == "before_selection":
        os._exit(90)
    if selected and destination == "repair.json" and phase == "before_repair_intent":
        os._exit(99)
    if selected and destination == "ack.json" and phase == "ack_write_error":
        raise OSError("injected acknowledgement storage failure")
    if selected and destination == "recovery.json" and phase == "before_recovery_record":
        os._exit(112)
    if selected and destination == "attempt.json" and phase == "before_repair_selection":
        os._exit(100)
    if destination == "owner.json" and phase == "before_work_recreation":
        os._exit(95)
    if selected and destination == "cleanup.json" and phase == "cleanup_before_completion":
        if json.loads((parent / source).read_text()).get("state") == "removed":
            os._exit(105)
    if selected and destination == "record-state.json" and phase in (
            "cleanup_before_completion", "cleanup_before_remove", "gate_cleanup"):
        cleanup = (json.loads((parent / source).read_text()).get("records") or {}).get("cleanup.json")
        if cleanup and phase == "cleanup_before_completion" and cleanup["state"] == "removed":
            os._exit(105)
    compacted_cleanup = None
    if selected and destination == "record-state.json" and phase.startswith("compacted_cleanup_"):
        compacted_cleanup = (json.loads((parent / source).read_text()).get("records") or {}).get("cleanup.json")
        if compacted_cleanup:
            boundary = "intent" if compacted_cleanup["state"] == "removing" else "outcome"
            if phase == "compacted_cleanup_error_before_" + boundary:
                raise OSError("injected compacted cleanup publication failure")
            if phase == "compacted_cleanup_before_" + boundary:
                os._exit(114)
    restoration_phase = None
    if selected and destination == "record-state.json" and phase.startswith("restoration_"):
        restoration_phase = json.loads((parent / source).read_text())["phase"]
        if phase == "restoration_before_" + restoration_phase:
            os._exit(116)
    result = original_replace(source, destination, **kwargs)
    if destination == "record-state.json" and selected:
        if phase == "output_intent":
            os._exit(130)
        if phase == "verified_move" and not (work / "results" / task / "diagnostics.txt").exists():
            os._exit(133)
        if phase == "gate_output_intent" or (phase == "gate_detached" and
                                             not (work / "results" / task / "diagnostics.txt").exists()):
            gate("output")
        if phase == "between_outputs" and set(os.listdir(work / "results" / task)) == {"summary.txt", "unused.txt"}:
            os._exit(131)
    if selected and destination == "gwflow_prepare-intent.json" and phase == "gate_submission_selection":
        gate("submission")
    if selected and phase.startswith("gate_admission_") and destination == phase.removeprefix("gate_admission_") + "-intent.json":
        gate("frontend")
    if selected and destination == "gwflow_prepare-intent.json" and phase == "after_submission_selection":
        raise KeyboardInterrupt
    if selected and destination == "attempt.json" and phase == "after_attempt_record":
        os._exit(122)
    if restoration_phase and phase == "restoration_after_" + restoration_phase:
        os._exit(117)
    if restoration_phase and phase == "restoration_error_after_" + restoration_phase:
        raise OSError("injected restoration synchronization uncertainty")
    if compacted_cleanup and phase == "compacted_cleanup_error_after_" + boundary:
        raise OSError("injected compacted cleanup replacement synchronization uncertainty")
    if compacted_cleanup and phase == "compacted_cleanup_after_" + boundary:
        os._exit(115)
    if selected and destination == "recovery.json" and phase == "recovery_second_write_interrupt" and recovery_writes == 2:
        raise KeyboardInterrupt
    if selected and destination == "recovery.json" and phase == "after_recovery_record":
        os._exit(113)
    if selected and destination == "ack.json" and phase == "after_preparation_ack":
        if "__gwflow_prepare__" in json.loads((parent / destination).read_text())["job"]:
            os._exit(110)
    if selected and destination == "ack.json" and phase == "after_computation_ack":
        job = json.loads((parent / destination).read_text())["job"]
        if "__gwflow_prepare__" not in job and "__gwflow_complete__" not in job:
            os._exit(109)
    if selected and destination == "ack.json" and phase.startswith("after_job_ack:"):
        job = json.loads((parent / destination).read_text())["job"]
        if f"__{phase.split(':', 1)[1]}__" in job:
            os._exit(111)
    cleanup_written = selected and (destination == "cleanup.json" or (
        destination == "record-state.json" and phase in ("cleanup_before_remove", "gate_cleanup")
        and (json.loads((parent / destination).read_text()).get("records") or {}).get("cleanup.json")))
    if cleanup_written and phase == "cleanup_before_remove":
        os._exit(102)
    if cleanup_written and phase == "gate_cleanup":
        gate("cleanup")
    if selected and phase == "gate_cleanup_path" and destination in ("cleanup.json", "record-state.json"):
        document = json.loads((parent / destination).read_text())
        cleanup = document if destination == "cleanup.json" else (document.get("records") or {}).get("cleanup.json")
        if cleanup and cleanup.get("removing_path"):
            gate("cleanup")
    if selected and destination == "attempt.json" and phase == "after_repair_selection":
        os._exit(101)
    if (destination == "owner.json" and phase == "before_work_install"
            and json.loads((parent / destination).read_text()).get("work_recreation")):
        os._exit(96)
    if (destination == "owner.json" and phase == "gate_root_intent"
            and json.loads((parent / destination).read_text()).get(f"{task}_recreation")):
        gate("frontend")
    if selected and destination == "current.json" and phase == "before_removal":
        os._exit(92)
    if selected and destination == "current.json" and phase == "gate_before_removal":
        gate("frontend")
    if selected and destination == "ready.json" and phase == "after_ready":
        os._exit(93)
    return result


def rename(source, destination, **kwargs):
    parent = directory(kwargs, "dst_dir_fd")
    if phase == "busy_output" and source == "diagnostics.txt":
        raise OSError(errno.EBUSY, "injected busy output")
    if phase == "gate_output_move" and source == "diagnostics.txt":
        gate("output")
    attempt_install = parent is not None and (
        parent.name == "tasks" and destination == task
        or parent.name == "attempts" and parent.parent.name == task)
    if attempt_install and phase == "before_attempt_install":
        os._exit(123)
    result = original_rename(source, destination, **kwargs)
    if attempt_install and phase == "after_attempt_install":
        os._exit(124)
    if phase == "restoration_during_install" and any(
            part.startswith(".restoring-") for part in directory(kwargs, "src_dir_fd").parts):
        os._exit(118)
    return result


def unlink(path, **kwargs):
    parent = directory(kwargs, "dir_fd")
    result = original_unlink(path, **kwargs)
    if parent is not None and parent.name.startswith(".gwflow-clean-"):
        parent = parent.parent
    if phase == "during_removal" and parent == work / "results" / task:
        os._exit(94)
    if phase == "output_error_after_unlink" and parent == work / "results" / task:
        raise OSError("injected removal synchronization failure")
    if phase == "cleanup_during_remove" and parent is not None and work / "work" / task in parent.parents:
        os._exit(103)
    if phase == "cleanup_remove_error" and parent is not None and work / "work" / task in parent.parents:
        raise OSError("injected cleanup removal failure")
    if phase == "cleanup_remove_interrupt" and parent is not None and work / "work" / task in parent.parents:
        raise KeyboardInterrupt
    return result


def rmdir(path, **kwargs):
    parent = directory(kwargs, "dir_fd")
    if phase == "cleanup_staging_error" and parent is not None and "/staging/" in str(parent) + "/":
        raise OSError("injected staging removal failure")
    result = original_rmdir(path, **kwargs)
    if phase == "after_private_removal" and str(path).startswith(".gwflow-clean-"):
        os._exit(134)
    if phase == "cleanup_after_workspace_remove" and parent == work / "work" / task:
        os._exit(104)
    return result


def link(source, destination, **kwargs):
    parent = directory(kwargs, "dst_dir_fd")
    installed_owner = destination == "owner.json" and parent == work / ".gwf/gwflow"
    if destination == "owner.json" and parent is not None and parent.name.startswith(".gwflow-bootstrap-"):
        bootstrap_fault("owner")
    if installed_owner:
        bootstrap_fault("install")
        if phase == "bootstrap_gate":
            gate("bootstrap")
    selected = parent is not None and f"/tasks/{task}/" in str(parent) + "/"
    if selected and destination == "record-state.json" and phase == "before_record_state":
        os._exit(125)
    result = original_link(source, destination, **kwargs)
    if installed_owner:
        bootstrap_fault("installed")
    if selected and destination == "record-state.json" and phase == "after_record_state":
        os._exit(126)
    if phase == "restoration_during_reconstruction" and parent is not None and any(
            part.startswith(".restoring-") for part in parent.parts):
        os._exit(119)
    return result


def mkdir(path, *args, **kwargs):
    result = original_mkdir(path, *args, **kwargs)
    parent = directory(kwargs, "dir_fd")
    if str(path).startswith(".gwflow-bootstrap-"):
        bootstrap_fault("allocation")
    if parent == work / ".gwf" and path == "gwflow":
        bootstrap_fault("root")
    if parent == work and path in ("work", "results", "explicit-staging"):
        bootstrap_fault(str(path))
    if parent == work / ".gwf/gwflow" and path == "staging":
        bootstrap_fault("staging")
    if phase == "after_attempt_allocation" and parent is not None and parent.name == "attempts" and parent.parent.name == task:
        os._exit(127)
    if phase == "after_private_allocation" and str(path).startswith(".initializing-"):
        os._exit(128)
    return result


os.replace, os.unlink, os.rename, os.rmdir = replace, unlink, rename, rmdir
os.mkdir = mkdir
os.open, os.fsync = open_file, fsync
os.link = link
if phase == "bootstrap_private_gate":
    original_identity = owned_files.identity

    def gate_allocation(path):
        identity = original_identity(path)
        if Path(path).name.startswith(".gwflow-bootstrap-"):
            gate("bootstrap")
        return identity

    owned_files.identity = gate_allocation
if phase.startswith("rename_error_"):
    error_name, _, phase = phase.removeprefix("rename_error_").partition(":")
    load = ctypes.CDLL

    def failed_rename(src, source, dst, destination, flags):
        if phase == "output_collision":
            os.symlink("summary.txt", destination, dir_fd=dst)
        ctypes.set_errno(getattr(errno, error_name))
        return -1

    def library(name, **kwargs):
        result = load(name, **kwargs)
        if name is None:
            result.renameat2 = None if error_name == "missing" else failed_rename
        return result

    ctypes.CDLL = library
if phase in ("after_work_install", "occupied_at_root_install"):
    rename_new = owned_files.rename_exclusive

    def install_root(source, destination, src, dst):
        if phase == "occupied_at_root_install":
            raise FileExistsError(errno.EEXIST, "injected occupied destination", destination)
        rename_new(source, destination, src, dst)
        if destination == "work":
            os._exit(97)

    owned_files.rename_exclusive = install_root
if phase == "gate_resumed_root":
    recreate = Store.recreate_root

    def gate_recreation(store, key, *args, **kwargs):
        if key == task and store.owner.get(f"{key}_recreation"):
            gate("frontend")
        return recreate(store, key, *args, **kwargs)

    Store.recreate_root = gate_recreation
main()
