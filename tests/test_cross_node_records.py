"""Concurrent sessions whose advisory locks are local to each worker."""

import errno
import fcntl
import json
import multiprocessing
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from gwf.exceptions import WorkflowError

from gwflow.attempts import record_guard
from gwflow.inspection import observation_cache
from gwflow.storage import owned_files
from gwflow.attempts.records import AttemptRecords


def publish_on_peer(task, attempt, name, channel):
    records = AttemptRecords(task, attempt)
    with (task / "node-b.lock").open("w") as local:
        flock = fcntl.flock

        def local_lock(fd, mode):
            flock(local, mode)
            channel.send("locked")

        channel.recv()
        with patch.object(fcntl, "flock", local_lock):
            try:
                records.publish(name, {"writer": "B"}, replace=False)
            except FileExistsError:
                channel.send("exists")
            else:
                channel.send("published")


class CrossNodeRecordTests(unittest.TestCase):
    def new_records(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        task = Path(temporary.name)
        attempt = dict(owner="c" * 32, task="demo", attempt="a" * 32)
        records = AttemptRecords(task, attempt)
        records.initialize()
        return task, attempt, records

    def records_with_root(self):
        task, attempt, records = self.new_records()
        return task / "attempts" / attempt["attempt"], records

    def records_with_peer(self, mode):
        root, records = self.records_with_root()
        peer = root / (f".record-access-{mode}-" + "f" * 32)
        peer.symlink_to("remote/boot/123")
        return root, records, peer

    def overlap(self, phase, hook, *, same_name=False):
        task, attempt, records = self.new_records()
        path = task / "attempts" / attempt["attempt"] / "record-state.json"
        if phase == "compacted":
            state = json.loads(path.read_text())
            state.update(phase=phase, records={})
            path.write_text(json.dumps(state))
        name = "a.json" if same_name else "b.json"
        context = multiprocessing.get_context("spawn")
        channel, peer = context.Pipe()
        child = context.Process(target=publish_on_peer, args=(task, attempt, name, peer))
        child.start()
        peer.close()
        original = getattr(owned_files, hook)
        started = False

        def interleave(*args, **kwargs):
            nonlocal started
            target = args[1] if hook == "_regular_at" else args[0]
            if not started and target == path:
                started = True
                channel.send("go")
                self.assertTrue(channel.poll(10))
                self.assertEqual(channel.recv(), "locked")
                # Give an unprotected peer time to finish. A coordinated
                # peer can proceed as soon as A exits its write session.
                channel.poll(0.25)
            return original(*args, **kwargs)

        try:
            with observation_cache.planning_pass():
                with patch.object(owned_files, hook, interleave):
                    records.publish("a.json", {"writer": "A"}, replace=False)
                self.assertTrue(started)
                self.assertTrue(channel.poll(10))
                self.assertEqual(channel.recv(), "exists" if same_name else "published")
                if not same_name:
                    self.assertEqual(records.read(name), {"writer": "B"})
        finally:
            channel.close()
            child.join(10)
            if child.is_alive():
                child.kill()
                child.join()
        self.assertEqual(child.exitcode, 0)
        fresh = AttemptRecords(task, attempt)
        self.assertEqual(fresh.read("a.json"), {"writer": "A"})
        if not same_name:
            self.assertEqual(fresh.read("b.json"), {"writer": "B"})
            self.assertEqual(json.loads(path.read_text())["revision"], 2)

    def test_sibling_publications_preserve_both_records_and_revisions(self):
        for phase in ("individual", "compacted"):
            for hook in ("_regular_at", "publish"):
                with self.subTest(phase=phase, hook=hook):
                    self.overlap(phase, hook)

    def test_exclusive_publication_cannot_overwrite_the_winner(self):
        for phase in ("individual", "compacted"):
            with self.subTest(phase=phase):
                self.overlap(phase, "publish", same_name=True)

    def test_interrupted_remote_session_requires_confirmed_inactivity(self):
        task, attempt, records = self.new_records()
        submission = "demo__left__" + "1" * 32 + "__" + "2" * 32
        pid = os.fork()
        if pid == 0:
            try:
                os.environ.update(SLURM_JOB_ID="123", SLURM_JOB_NAME=submission)
                with records.access(write=True):
                    records.publish("a.json", {"writer": "A"})
                    os._exit(71)
            finally:
                os._exit(72)
        self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 71)
        with (patch.object(record_guard, "_boot", return_value="0" * 32),
              patch.object(record_guard, "_WAIT", 0),
              patch("gwflow.backends.slurm_observations.call") as scheduler):
            for response in ("", "123|COMPLETED|different", f"123|RUNNING|{submission}"):
                scheduler.side_effect = ["", response]
                with self.assertRaisesRegex(WorkflowError, "still held"):
                    records.publish("b.json", {"writer": "B"})
            scheduler.side_effect = ["", f"123|FAILED|{submission}"]
            records.publish("b.json", {"writer": "B"}, replace=False)
        self.assertEqual(records.read("a.json"), {"writer": "A"})
        self.assertEqual(records.read("b.json"), {"writer": "B"})

    def test_peer_withdrawal_during_inspection_and_unsafe_substitution(self):
        task, attempt, records = self.new_records()
        marker = task / "attempts" / attempt["attempt"] / (".record-access-w-" + "f" * 32)
        marker.symlink_to("peer")
        original = os.stat

        def withdraw(path, *args, **kwargs):
            if path == marker.name:
                fd = os.open(marker, os.O_PATH | os.O_NOFOLLOW)
                try:
                    marker.unlink()
                    return os.fstat(fd)  # concurrent stat can observe zero links
                finally:
                    os.close(fd)
            return original(path, *args, **kwargs)

        with patch("os.stat", side_effect=withdraw):
            records.publish("a.json", {"writer": "A"})
        marker.write_text("unowned")
        with self.assertRaises(WorkflowError):
            records.publish("a.json", {"writer": "B"})
        self.assertEqual(marker.read_text(), "unowned")
        marker.unlink()
        self.assertEqual(records.read("a.json"), {"writer": "A"})

    def test_substituted_access_marker_cannot_authorize_publication(self):
        root, records = self.records_with_root()
        with self.assertRaises(WorkflowError), records.access(write=True):
            marker, = root.glob(".record-access-w-*")
            marker.unlink()
            marker.write_text("unowned")
            records.publish("a.json", {"writer": "A"})
        self.assertEqual(marker.read_text(), "unowned")
        marker.unlink()
        self.assertIsNone(records.read("a.json"))

    def test_empty_writer_target_after_publication_retries_only_verification(self):
        root, records = self.records_with_root()
        readlink = os.readlink
        empty = False

        def verify(path, **kwargs):
            nonlocal empty
            owner = readlink(path, **kwargs)
            if str(path).startswith(".record-access-w-") and (root / "a.json").exists() and not empty:
                empty = True
                return ""
            return owner

        with patch("os.readlink", verify):
            records.publish("a.json", {"writer": "A"}, replace=False)
        self.assertTrue(empty)
        self.assertEqual(records.read("a.json"), {"writer": "A"})
        self.assertEqual(json.loads((root / "record-state.json").read_text())["revision"], 1)
        self.assertFalse(list(root.glob(".record-access-*")))

    def test_substituted_reader_during_inspection_retry_is_preserved(self):
        readlink, stat = os.readlink, os.stat
        for fault in ("empty read", "busy stat"):
            with self.subTest(fault=fault):
                root, records, peer = self.records_with_peer("r")
                pending = True

                def busy_stat(path, **kwargs):
                    nonlocal pending
                    if path == peer.name and pending and fault == "busy stat":
                        pending = False
                        raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), path)
                    return stat(path, **kwargs)

                def substitute(path, **kwargs):
                    nonlocal pending
                    owner = readlink(path, **kwargs)
                    if path == peer.name:
                        if pending:
                            pending = False
                            return ""
                        replacement = root / "replacement"
                        replacement.symlink_to(owner)
                        replacement.replace(peer)
                    return owner

                with (patch("os.readlink", substitute), patch("os.stat", busy_stat),
                      self.assertRaisesRegex(WorkflowError, "marker changed")):
                    records.read("a.json")
                self.assertEqual(list(root.glob(".record-access-*")), [peer])
                self.assertEqual(os.readlink(peer), "remote/boot/123")

    def test_empty_verification_and_busy_removal_share_one_retry_limit(self):
        root, records = self.records_with_root()
        readlink = os.readlink
        marker = None
        reads = 0

        def alternating(path, **kwargs):
            nonlocal reads
            if path == marker:
                reads += 1
                if reads % 2:
                    return ""
            return readlink(path, **kwargs)

        def busy(path, **kwargs):
            self.assertEqual(path, marker)
            raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), path)

        with (patch("os.readlink", alternating), patch("os.remove", busy), patch("time.sleep") as sleep,
              self.assertRaisesRegex(WorkflowError, "Cannot remove .*Retry")):
            with records.access() as reader:
                marker = reader.marker.name
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [0.002, 0.004, 0.008, 0.016, 0.032])
        self.assertEqual(list(root.glob(".record-access-*")), [root / marker])

    def test_unresolved_empty_peer_fails_closed_and_withdraws_only_our_marker(self):
        root, records, peer = self.records_with_peer("r")
        readlink = os.readlink
        busy = OSError(errno.EBUSY, os.strerror(errno.EBUSY), peer.name)
        io_error = OSError(errno.EIO, os.strerror(errno.EIO), peer.name)
        for replies, reason in (
            ([""] * 6, "empty symlink target"),
            (["", busy] * 3, os.strerror(errno.EBUSY)),
            (["", "unknown"], "Malformed"),
            (["", io_error], os.strerror(errno.EIO)),
        ):
            with self.subTest(reason=reason):
                def interrupted(path, **kwargs):
                    if path != peer.name:
                        return readlink(path, **kwargs)
                    reply = replies.pop(0)
                    if isinstance(reply, OSError):
                        raise reply
                    return reply

                before = len(os.listdir("/proc/self/fd"))
                with patch("os.readlink", interrupted), self.assertRaises(WorkflowError) as failure:
                    records.read("a.json")
                self.assertEqual(len(os.listdir("/proc/self/fd")), before)
                self.assertFalse(replies)
                self.assertIn(peer.name, str(failure.exception))
                self.assertIn(reason, str(failure.exception))
                self.assertRegex(str(failure.exception), "Retry|Check|Confirm")
                self.assertEqual(list(root.glob(".record-access-*")), [peer])
                self.assertEqual(os.readlink(peer), "remote/boot/123")

    def test_busy_unlink_on_last_try_does_not_repeat_publication(self):
        root, records = self.records_with_root()
        attempts = []

        def busy(path, **kwargs):
            attempts.append(path)
            if len(attempts) == 6:
                os.unlink(path, **kwargs)
            raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), path)

        with patch("os.remove", busy), patch("time.sleep"):
            records.publish("a.json", {"writer": "A"}, replace=False)
        self.assertEqual(len(attempts), 6)
        self.assertEqual(len(set(attempts)), 1)
        self.assertEqual(records.read("a.json"), {"writer": "A"})
        self.assertEqual(json.loads((root / "record-state.json").read_text())["revision"], 1)
        self.assertFalse(list(root.glob(".record-access-*")))

    def test_busy_unlink_does_not_suppress_session_failure(self):
        root, records = self.records_with_root()

        def busy(path, **kwargs):
            os.unlink(path, **kwargs)
            raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), path)

        with patch("os.remove", busy), self.assertRaisesRegex(RuntimeError, "reader failed"):
            with records.access():
                raise RuntimeError("reader failed")
        self.assertFalse(list(root.glob(".record-access-*")))

    def test_only_busy_unlink_can_be_reconciled(self):
        for code in (errno.EIO, errno.ENOENT):
            with self.subTest(code=code):
                root, records = self.records_with_root()

                def failed(path, **kwargs):
                    os.unlink(path, **kwargs)
                    raise OSError(code, os.strerror(code), path)

                with patch("os.remove", failed), self.assertRaises(WorkflowError):
                    records.read("a.json")
                self.assertFalse(list(root.glob(".record-access-*")))

    def test_busy_verification_then_missing_is_not_a_completed_unlink(self):
        root, records = self.records_with_root()

        def lose_marker(path, **kwargs):
            os.unlink(path, **kwargs)
            raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), path)

        with self.assertRaisesRegex(WorkflowError, "marker disappeared during removal"):
            with patch("os.readlink", wraps=os.readlink) as readlink, records.access():
                readlink.side_effect = lose_marker
        self.assertFalse(list(root.glob(".record-access-*")))

    def test_busy_unlink_requires_both_lookup_and_listing_to_confirm_absence(self):
        stat, listdir = os.stat, os.listdir
        for missing in ("lookup", "listing"):
            with self.subTest(missing=missing):
                root, records = self.records_with_root()
                busy = []

                def refuse(path, **kwargs):
                    busy.append(path)
                    raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), path)

                def lookup(path, *args, **kwargs):
                    if missing == "lookup" and path in busy:
                        raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), path)
                    return stat(path, *args, **kwargs)

                def listing(directory):
                    return [name for name in listdir(directory) if missing != "listing" or name not in busy]

                with (patch("os.stat", lookup), patch("os.listdir", listing), patch("os.remove", refuse),
                      patch("time.sleep"), self.assertRaises(WorkflowError)):
                    records.read("a.json")
                self.assertEqual(list(root.glob(".record-access-*")), [root / busy[0]])

    def test_missing_state_open_retries_only_the_pinned_document(self):
        original = os.open
        for fault, count in (("transient", 2), ("replacement", 2), ("persistent", 6), ("permission", 1)):
            with self.subTest(fault=fault):
                root, records = self.records_with_root()
                state = root / "record-state.json"
                attempts = []

                def intercept(path, *args, **kwargs):
                    if path == state.name:
                        attempts.append(kwargs["dir_fd"])
                        if fault == "permission":
                            raise PermissionError(errno.EACCES, os.strerror(errno.EACCES), path)
                        if len(attempts) == 1 or fault == "persistent":
                            if fault == "replacement":
                                other = root / "replacement"
                                other.write_bytes(state.read_bytes())
                                other.replace(state)
                            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), path)
                    return original(path, *args, **kwargs)

                with patch("os.open", intercept), patch("time.sleep"):
                    if fault == "transient":
                        self.assertIsNone(records.read("a.json"))
                    else:
                        reason = "changed" if fault == "replacement" else "Cannot open"
                        with self.assertRaisesRegex(WorkflowError, reason):
                            records.read("a.json")
                self.assertEqual(attempts, [attempts[0]] * count)
                self.assertFalse(list(root.glob(".record-access-*")))

    def test_missing_own_marker_during_cleanup_fails_closed(self):
        root, records = self.records_with_root()
        with self.assertRaisesRegex(WorkflowError, "marker disappeared during removal"):
            with records.access() as reader:
                (root / reader.marker.name).unlink()

    def test_only_a_peer_can_withdraw_after_an_empty_read(self):
        root, records, peer = self.records_with_peer("w")
        readlink = os.readlink

        def withdraw(path, **kwargs):
            owner = readlink(path, **kwargs)
            if str(path).startswith(".record-access-w-"):
                os.unlink(path, **kwargs)
                return ""
            return owner

        with patch("os.readlink", withdraw):
            self.assertIsNone(records.read("a.json"))
            self.assertFalse(peer.is_symlink())
            with self.assertRaisesRegex(WorkflowError, "marker disappeared"):
                records.publish("a.json", {"writer": "A"})
        self.assertIsNone(records.read("a.json"))
        self.assertFalse(list(root.glob(".record-access-*")))

    def test_busy_metadata_cannot_hide_a_bad_owner_after_an_empty_read(self):
        readlink, stat = os.readlink, os.stat
        for participant, owner, reason in (
            ("peer", "bad", "Malformed"),
            ("peer", "other/boot/325", "marker changed"),
            ("caller", "other/boot/325", "marker changed"),
        ):
            with self.subTest(participant=participant, owner=owner):
                root, records, peer = self.records_with_peer("r")
                marker = peer.name if participant == "peer" else None
                replies = ["", owner]
                busy = False

                def bad_owner(path, **kwargs):
                    nonlocal busy
                    if path == marker and replies:
                        reply = replies.pop(0)
                        busy = bool(reply)
                        return reply
                    return readlink(path, **kwargs)

                def busy_stat(path, **kwargs):
                    nonlocal busy
                    if path == marker and busy:
                        busy = False
                        raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), path)
                    return stat(path, **kwargs)

                with (patch("os.readlink", bad_owner), patch("os.stat", busy_stat),
                      self.assertRaisesRegex(WorkflowError, reason)):
                    with records.access() as reader:
                        if marker is None:
                            marker = reader.marker.name
                self.assertEqual(set(root.glob(".record-access-*")), {peer, root / marker})
