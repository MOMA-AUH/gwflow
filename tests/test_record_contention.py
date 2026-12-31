"""Filesystem contention during installed workflow operations."""

from contextlib import chdir
import errno
from itertools import groupby
import json
import os
import shutil
import subprocess
import sys
import time
from unittest.mock import patch

from click.testing import CliRunner
from gwflow.cli import main

from support import FIXTURES, LocalBackendTestCase
import test_graphs


class RecordContentionTests(LocalBackendTestCase):
    write_graph = test_graphs.TaskGraphTests.configure_workflow
    inject = test_graphs.TaskGraphTests.inject

    def configure_workflow(self, **options):
        self.write_graph(**options)

    def submit(self, jobs):
        shutil.copy(FIXTURES / "job_fault.py", self.work)
        (self.work / "job-fault.json").write_text(json.dumps({"jobs": jobs}))
        self.cli("-b", "recovery_fixture", "run", env=self.inject(job_fault_prefixes=list(jobs)))

    def test_busy_marker_removal_during_computation_and_completion(self):
        self.submit({"sample__left": {"busy_remove": "r"}, "sample__gwflow_complete": {"busy_remove": "w"}})
        self.finish()
        for mode in ("r", "w"):
            self.assertTrue((self.work / f"busy-{mode}").exists())
        reuse = self.cli("run")
        self.assertNoSubmissions(reuse)
        self.assertIn("Reuse", reuse)
        self.assertEqual((self.work / "results/sample/result.txt").read_text(), "leftright")
        self.assertCountEqual((self.work / "trace").read_text().splitlines(), ["left", "right", "join"])
        self.assertFalse(list(self.work.rglob(".record-access-*")))

    def dry_run_with_marker_fault(self, operation, fault, *, success=True):
        original = getattr(os, operation)
        attempts = []

        def intercept(*args, **kwargs):
            name = args[1] if operation == "symlink" else args[0]
            if str(name).startswith(".record-access-"):
                attempts.append(name)
                result = fault(name, kwargs["dir_fd"], len(attempts))
                if result is not None:
                    return result
            return original(*args, **kwargs)

        with chdir(self.work), patch.object(os, operation, intercept):
            before = len(os.listdir("/proc/self/fd"))
            result = CliRunner().invoke(main, ["run", "--dry-run"])
            self.assertEqual(len(os.listdir("/proc/self/fd")), before)
        self.assertTrue(attempts)
        self.assertEqual(result.exit_code == 0, success, result.output or result.exception)
        return attempts, result.output

    def test_transient_creation_or_inspection_failure_preserves_reuse(self):
        self.run_complete()

        def busy_once(name, directory, count):
            if count == 1:
                raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), name)

        for operation in ("stat", "readlink", "symlink"):
            with self.subTest(operation=operation):
                _, output = self.dry_run_with_marker_fault(operation, busy_once)
                self.assertIn("Reuse", output)
                self.assertFalse(list(self.work.rglob(".record-access-*")))

    def replace_marker(self, name, directory):
        owner = os.readlink(name, dir_fd=directory)
        os.symlink(owner, "replacement", dir_fd=directory)
        os.replace("replacement", name, src_dir_fd=directory, dst_dir_fd=directory)

    def test_replaced_marker_during_inspection_or_removal_is_preserved(self):
        self.run_complete()

        def replace(name, directory, count):
            if count == 1:
                self.replace_marker(name, directory)
                raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), name)

        for operation in ("readlink", "remove"):
            with self.subTest(operation=operation):
                attempts, output = self.dry_run_with_marker_fault(operation, replace, success=False)
                self.assertIn("marker changed", output)
                marker, = self.work.rglob(".record-access-*")
                self.assertEqual(marker.name, attempts[0])
                self.assertTrue(marker.is_symlink())
                marker.unlink()

    def test_uncertain_creation_never_adopts_an_existing_marker(self):
        self.run_complete()
        symlink = os.symlink

        def collision(name, directory, count):
            if count == 1:
                symlink("other/host/123", name, dir_fd=directory)
                raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), name)

        attempts, output = self.dry_run_with_marker_fault("symlink", collision, success=False)
        self.assertIn("already exists", output)
        marker, = self.work.rglob(".record-access-*")
        self.assertEqual(marker.name, attempts[0])
        self.assertEqual(os.readlink(marker), "other/host/123")

    def create_peer(self, mode, owner):
        self.run_complete()
        state, = self.work.rglob("record-state.json")
        peer = state.with_name(f".record-access-{mode}-" + "0" * 32)
        peer.symlink_to(owner)
        return peer

    def test_malformed_peer_blocks_reuse_without_leaking_our_marker(self):
        peer = self.create_peer("r", "unknown")
        output = self.cli("run", "--dry-run", success=False)
        self.assertIn("Malformed", output)
        self.assertIn(peer.name, output)
        self.assertEqual(list(self.work.rglob(".record-access-*")), [peer])
        self.assertEqual(os.readlink(peer), "unknown")

    def test_persistent_busy_and_unrelated_peer_errors_withdraw_only_our_marker(self):
        peer = self.create_peer("w", "remote/boot/123")
        for code in (errno.EBUSY, errno.EIO):
            with self.subTest(code=code):
                def fail(name, directory, count):
                    if name == peer.name:
                        if count > 30:
                            raise AssertionError("excessive retries")
                        raise OSError(code, os.strerror(code), name)

                attempts, output = self.dry_run_with_marker_fault("readlink", fail, success=False)
                self.assertIn(peer.name, output)
                self.assertIn(os.strerror(code), output)
                # Planning can open multiple independent reader sessions.
                for name, calls in groupby(attempts):
                    if name == peer.name:
                        self.assertEqual(len(list(calls)), 6 if code == errno.EBUSY else 1)
                if code == errno.EBUSY:
                    self.assertIn("Retry", output)
                self.assertEqual(list(self.work.rglob(".record-access-*")), [peer])

    def test_elapsed_time_during_mixed_retries_never_resolves_a_remote_writer(self):
        peer = self.create_peer("w", "remote/boot/123")
        clock = time.monotonic
        elapsed = 0

        def empty_then_busy(name, directory, count):
            nonlocal elapsed
            if name == peer.name:
                elapsed += 120
                if elapsed == 120:
                    return ""
                if elapsed == 240:
                    raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), name)

        with patch("time.monotonic", lambda: clock() + elapsed):
            _, output = self.dry_run_with_marker_fault("readlink", empty_then_busy, success=False)
        self.assertIn("still held by remote/boot/123", output)
        self.assertIn("Confirm owner inactivity", output)
        self.assertEqual(list(self.work.rglob(".record-access-*")), [peer])

    def test_busy_removal_with_confirmed_absence_preserves_reuse(self):
        self.run_complete()

        def removed_but_busy(name, directory, count):
            os.unlink(name, dir_fd=directory)
            raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), name)

        attempts, output = self.dry_run_with_marker_fault("remove", removed_but_busy)
        self.assertEqual(len(attempts), len(set(attempts)))
        self.assertIn("Reuse", output)
        self.assertFalse(list(self.work.rglob(".record-access-*")))

    def test_cleanup_writer_withdraws_while_two_status_readers_are_busy(self):
        self.run_complete()
        state, = self.work.rglob("record-state.json")
        before = state.read_bytes()
        readers = []
        for label in ("first", "second"):
            reader = subprocess.Popen(
                [sys.executable, FIXTURES / "record_reader.py", label],
                cwd=self.work, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            )
            self.addCleanup(self.stop_worker, reader)
            readers.append(reader)
        release = self.work / "release"
        self.addCleanup(release.touch)
        self.wait_for(lambda: all((self.work / name).exists() for name in ("first", "second")))
        held = set(state.parent.glob(".record-access-r-*"))
        self.assertEqual(len(held), 2)
        remove = os.remove
        busy = []

        def withdraw(name, **kwargs):
            if str(name).startswith(".record-access-w-") and not release.exists():
                self.assertEqual(state.read_bytes(), before)
                self.assertEqual(set(state.parent.glob(".record-access-r-*")), held)
                busy.append(name)
                if len(busy) == 1:
                    raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), name)
                release.touch()
            return remove(name, **kwargs)

        with chdir(self.work), patch("os.remove", withdraw):
            result = CliRunner().invoke(main, ["clean", "--delete", "sample"])
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertEqual(len(busy), 2)
        self.assertEqual(busy[0], busy[1])
        for reader in readers:
            output, _ = reader.communicate(timeout=10)
            self.assertEqual(reader.returncode, 0, output)
            self.assertIn("reusable", output)
        self.assertNotEqual(state.read_bytes(), before)
        self.assertFalse(list(self.work.rglob(".record-access-*")))
        self.assertIn("Reuse", self.cli("run", "--dry-run"))

    def test_persistent_worker_contention_recovers_after_owner_exit(self):
        self.submit({"sample__left": {"busy_remove": "r", "persistent": True}})
        self.settle()
        log = self.cli("logs", "sample__left", "--stderr", "--no-pager")
        self.assertIn("Cannot remove attempt record access marker", log)
        self.assertIn("Retry", log)
        self.assertFalse((self.work / "results/sample").exists())
        self.assertNotIn("left", (self.work / "trace").read_text().splitlines())
        self.cli("run")
        self.settle()
        self.assertIn("Reuse", self.cli("run", "--dry-run"))
        self.assertFalse(list(self.work.rglob(".record-access-*")))
        self.assertCountEqual((self.work / "trace").read_text().splitlines(), ["left", "right", "join"])

    def test_same_owner_substitution_during_removal_retry_is_preserved(self):
        self.run_complete()
        target = None
        readlink = os.readlink

        def busy_once(name, directory, count):
            nonlocal target
            if count == 1:
                target = name
                raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), name)

        def substitute(name, **kwargs):
            nonlocal target
            if name == target:
                target = None
                self.replace_marker(name, kwargs["dir_fd"])
            return readlink(name, **kwargs)

        with patch("os.readlink", substitute):
            attempts, output = self.dry_run_with_marker_fault("remove", busy_once, success=False)
        self.assertIn("marker changed", output)
        marker, = self.work.rglob(".record-access-*")
        self.assertEqual(marker.name, attempts[0])
