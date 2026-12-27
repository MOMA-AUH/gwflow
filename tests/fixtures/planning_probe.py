"""Count real I/O while invoking the installed CLI; never replace planner code.

Usage: python planning_probe.py report.json status [CLI arguments...]
Counts are attempted OS calls and Python stream reads, not kernel syscalls.
Phase times include instrumentation overhead and are not latency benchmarks.
json_bytes counts UTF-8 input bytes consumed by JSON decoders, not physical disk
traffic. RSS is the process high-water mark in KiB on Linux. Set
GWFLOW_PROBE_MEMORY=1 for optional Python allocation tracing (with extra overhead).
"""

from collections import Counter, defaultdict
import ctypes
import errno
import io
import json
import os
from pathlib import Path
import stat
import sys
import resource
import tracemalloc
import time


class Probe:
    def __init__(self):
        self.phase = "startup"
        self.start_alias = os.environ.get("GWFLOW_PROBE_START_ALIAS")
        self.frames = {}
        self.counts = defaultdict(Counter)
        self.paths = defaultdict(Counter)
        self.seconds = Counter()
        self.changed = time.perf_counter()
        self.fds = {}
        self.peak = 0
        self.originals = {}
        self.document_decodes = Counter()
        self.peak_cached_documents = 0
        self.producer_depth = 0
        self.peak_producer_depth = 0
        self.lookup = None
        self.lookups = []
        self.read_marker = None
        self.cleanup_evidence = defaultdict(set)

    def switch(self, phase):
        now = time.perf_counter()
        self.seconds[self.phase] += now - self.changed
        self.changed, self.phase = now, phase

    def profile(self, frame, event, arg):
        if (frame.f_code.co_name == "_openat2"
                and frame.f_globals.get("__name__") == "gwflow.storage.owned_files"):
            path = str(frame.f_locals["path"])
            if event == "call":
                self.counts[self.phase]["directory_opens"] += 1
                self.paths[self.phase]["directory_opens:" + path] += 1
            elif event == "return":
                if arg is not None:
                    self.counts[self.phase]["openat2_success"] += 1
                    self.opened(arg, path)
                elif frame.f_locals.get("error") in (errno.ENOSYS, errno.EPERM):
                    self.counts[self.phase]["openat2_unavailable"] += 1
        if event == "call":
            module = frame.f_globals.get("__name__", "")
            name = frame.f_code.co_name
            if module == "gwflow.attempts.store" and name == "recorded_current":
                self.lookup = Counter()
            if (self.lookup is not None and module == "gwflow.storage.owned_files"
                    and name == "read_json" and frame.f_locals["path"].name == "current.json"):
                self.lookup["logical:current.json"] += 1
            if self.lookup is not None and frame.f_code.co_qualname == "AttemptRecords.read":
                self.lookup["logical:" + frame.f_locals["name"]] += 1
            if (module == "gwflow.attempts.store" and name == "_overlap"
                    and frame.f_back.f_code.co_name == "validate_result_ownership"):
                self.counts[self.phase]["ownership_comparisons"] += 1
            if module == "gwflow.attempts.store" and name == "input_baseline":
                self.counts[self.phase]["input_validations"] += 1
            if module == "gwflow.attempts.store" and name == "require_producers":
                self.producer_depth += 1
                self.peak_producer_depth = max(self.peak_producer_depth, self.producer_depth)
            if module == "json" and name == "loads":
                payload = frame.f_locals["s"]
                self.counts[self.phase]["json_decodes"] += 1
                self.counts[self.phase]["json_bytes"] += len(payload.encode("utf-8") if isinstance(payload, str) else payload)
                caller = frame.f_back
                if caller.f_globals.get("__name__") == "json" and caller.f_code.co_name == "load":
                    stream = caller.f_locals["fp"]
                    try:
                        path = self.fds.get(stream.fileno(), str(getattr(stream, "name", "unknown")))
                    except (OSError, ValueError, io.UnsupportedOperation):
                        path = str(getattr(stream, "name", "unknown"))
                    self.lookup_operation("decode", path)
                    if path.endswith("/record-state.json"):
                        self.document_decodes[path] += 1
            phase = None
            if module == "gwflow.planning.inspection" and name == "plan_workflow":
                phase = "planning"
            elif module.startswith("gwf.backends.") or module in ("state_backend", "recovery_backend"):
                phase = "backend"
                if ((module == "gwf.backends.local" and name == "send"
                     and frame.f_locals.get("kind") == "get_task_states")
                        or module == "gwf.backends.slurm" and name == "get_job_states"
                        or module == "state_backend" and name == "status"):
                    self.counts[phase]["scheduler_requests"] += 1
            elif module.startswith("gwflow.reports."):
                phase = "rendering"
            elif module == "gwflow.inputs.image_cache" and name == "_pull":
                phase = "image_acquisition"
            elif name == "<module>":
                phase = "construction" if Path(frame.f_code.co_filename).name == "workflow.py" else "imports"
            if phase is not None:
                self.frames[id(frame)] = self.phase
                self.switch(phase)
        elif (event == "return" and frame.f_globals.get("__name__") == "gwflow.attempts.store"
              and frame.f_code.co_name == "recorded_current"):
            self.lookups.append(self.lookup)
            self.lookup = None
        elif (event == "return" and frame.f_globals.get("__name__") == "gwflow.attempts.store"
              and frame.f_code.co_name == "recorded_tasks" and arg is not None):
            self.counts[self.phase]["recorded_task_visits"] += len(arg)
        elif (event == "return" and frame.f_globals.get("__name__") == "gwflow.attempts.store"
              and frame.f_code.co_name == "require_producers"):
            self.producer_depth -= 1
        elif (event == "return" and frame.f_globals.get("__name__") == "gwflow.attempts.records"
              and frame.f_code.co_name == "read" and type(frame.f_locals.get("self")).__name__ == "_Documents"):
            self.peak_cached_documents = max(self.peak_cached_documents, len(frame.f_locals["self"].values))
        elif event == "return" and id(frame) in self.frames:
            self.switch(self.frames.pop(id(frame)))
        elif event == "c_call" and getattr(arg, "__name__", "") in ("read", "readinto", "readline"):
            stream = getattr(arg, "__self__", None)
            if isinstance(stream, io.IOBase):
                self.counts[self.phase]["stream_reads"] += 1
                try:
                    path = self.fds.get(stream.fileno())
                except (OSError, ValueError):
                    path = None
                if path:
                    self.paths[self.phase]["read:" + path] += 1
                    self.lookup_operation("read", path)

    def lookup_operation(self, operation, path):
        if self.lookup is None:
            return
        name = os.path.basename(path)
        if name.startswith(".record-access-"):
            name = "marker"
        if name in ("marker", "records.lock", "current.json", "record-state.json", "attempt.json", "ready.json"):
            self.lookup[operation + ":" + name] += 1

    def path(self, value, kwargs):
        if isinstance(value, int):
            return self.fds.get(value, f"fd:{value}")
        path = os.fsdecode(value)
        if not os.path.isabs(path):
            path = os.path.join(self.fds.get(kwargs.get("dir_fd"), os.getcwd()), path)
        return os.path.normpath(path)

    def opened(self, descriptor, path):
        self.fds[descriptor] = path
        # fdopen closes in C; remove stale descriptors before counting.
        for fd in list(self.fds):
            try:
                self.originals["fstat"](fd)
            except OSError:
                del self.fds[fd]
        self.peak = max(self.peak, len(self.fds))

    def operation(self, name):
        original = getattr(os, name)
        self.originals[name] = original

        def counted(*args, **kwargs):
            path = self.path(args[1] if name == "symlink" else args[0], kwargs)
            if name == "symlink" and self.start_alias == os.path.basename(path):
                self.paths.clear()
                self.start_alias = None
            if name in ("open", "symlink", "remove", "readlink"):
                self.lookup_operation(name, path)
            # Individual records expose which ownership files were checked
            # under each marker, even on a cache hit or an absent cleanup file.
            if name == "symlink" and os.path.basename(path).startswith(".record-access-r-"):
                self.read_marker = path
            elif name == "remove" and path == self.read_marker:
                self.read_marker = None
            elif (self.read_marker and name in ("stat", "open")
                  and os.path.basename(path) in ("cleanup.json", "ready.json", "staging.json")):
                self.cleanup_evidence[self.read_marker].add(path)
            category = ("directory_opens" if args[1] & os.O_DIRECTORY else "file_opens") if name == "open" else name
            self.counts[self.phase][category] += 1
            self.paths[self.phase][category + ":" + path] += 1
            result = original(*args, **kwargs)
            if name == "stat" and not kwargs.get("follow_symlinks", True) and stat.S_ISDIR(result.st_mode):
                self.counts[self.phase]["directory_checks"] += 1
                if sys._getframe(1).f_code.co_qualname == "_ReadDirectories.open":
                    self.counts[self.phase]["ancestry_stats"] += 1
            if name == "fstat" and stat.S_ISDIR(result.st_mode):
                self.counts[self.phase]["directory_fstats"] += 1
            if name in ("open", "dup"):
                self.opened(result, path)
            elif name == "close":
                self.fds.pop(args[0], None)
            return result

        setattr(os, name, counted)

    def __enter__(self):
        for name in ("fstat", "open", "dup", "close", "stat", "lstat", "readlink", "listdir",
                     "read", "access", "symlink", "remove"):
            self.operation(name)
        sys.setprofile(self.profile)
        return self

    def __exit__(self, *exc):
        sys.setprofile(None)
        self.switch("finished")
        for name, original in self.originals.items():
            setattr(os, name, original)

    def report(self):
        return {"counts": dict(self.counts), "paths": dict(self.paths), "seconds": dict(self.seconds),
                "document_decodes": dict(self.document_decodes),
                "recorded_lookups": self.lookups,
                "cleanup_sessions": [sorted(map(os.path.basename, paths))
                                     for paths in self.cleanup_evidence.values() if any(
                                         path.endswith("/staging.json") for path in paths)],
                "peak_cached_documents": self.peak_cached_documents,
                "peak_producer_depth": self.peak_producer_depth,
                "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "traced_memory_bytes": dict(zip(("current", "peak"), tracemalloc.get_traced_memory())) if tracemalloc.is_tracing() else None,
                "peak_opened_descriptors": self.peak, "path_depth": len(Path.cwd().parts) - 1}


if __name__ == "__main__":
    output, *arguments = sys.argv[1:]
    if os.environ.get("GWFLOW_PROBE_MEMORY"):
        tracemalloc.start()
    if failure := os.environ.get("GWFLOW_PROBE_FILTER_OPENAT2"):
        # Simulate an older kernel or a syscall filter at the libc boundary.
        original = ctypes.CDLL(None, use_errno=True).syscall

        def filtered(number, *args):
            if number == 437:
                ctypes.set_errno(errno.ENOSYS if failure == "ENOSYS" else errno.EPERM)
                return -1
            return original(number, *args)

        setattr(ctypes.CDLL, "syscall", staticmethod(filtered))
    probe = Probe()
    try:
        with probe:
            from gwflow.cli import main
            main(arguments, standalone_mode=False)
    finally:
        Path(output).write_text(json.dumps(probe.report(), indent=2) + "\n")
