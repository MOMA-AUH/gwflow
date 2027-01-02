"""Submission log/history keys and read cancellation in an installed real TTY."""

import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile

from gwf.log_storage import get_log_paths

from support import FIXTURES, LocalBackendTestCase
import test_graphs
import test_interactive_status
import test_logs


class StatusLogTerminalTests(LocalBackendTestCase):
    configure_workflow = test_graphs.TaskGraphTests.configure_workflow
    inject = test_graphs.TaskGraphTests.inject
    terminal = test_interactive_status.InteractiveStatusTests.terminal

    def test_alternate_entry_opens_the_retry_streams_from_the_local_submission_directory(self):
        self.check_retry_streams('local')

    def test_alternate_entry_opens_the_retry_streams_from_the_recorded_slurm_directory(self):
        env = {**test_graphs.TaskGraphTests.slurm_environment(self), 'GWFLOW_TEST_SLURM_TRACE_LOGS': '1'}
        self.check_retry_streams('slurm', env=env)
        # Older Slurm records have neither a per-Submission nor a store directory.
        (self.work / 'store/.gwf/gwflow/scheduler.json').unlink()
        session = self.terminal('status', 'sample', '--details', env=env, size=(240, 40))
        session.wait_for('3/3')
        checkpoint = session.send('jjl')
        session.wait_for('Choose log stream', after=checkpoint)
        checkpoint = session.send('\r')
        session.wait_for('RETRY_OUT', after=checkpoint)
        session.send('q')
        self.assertEqual(session.finish(), 0, session.text)

    def check_retry_streams(self, backend, *, env=None):
        fail = self.work / 'fail-left'
        fail.touch()
        store = self.work / 'store'
        store.mkdir()
        self.configure_workflow(working_dir=store, left_command=(
            f'if test -f {shlex.quote(str(fail))}; then echo FIRST_OUT; echo FIRST_ERR >&2; exit 1; fi; '
            'echo RETRY_OUT; echo RETRY_ERR >&2; printf left > same.txt'))
        alternate = test_logs.TaskLogTests.alternate_workflow(self)
        self.cli('-b', backend, 'run', env=env)
        self.settle()
        fail.unlink()
        self.cli('-b', backend, 'run', env=env)
        self.settle()
        # Older local stores have the directory on each Submission only.
        if backend == 'local':
            (store / '.gwf/gwflow/scheduler.json').unlink()
        index = self.cli('--file', alternate, 'logs', 'sample', '--history', '--details')
        current = re.search(r'sample__left: complete; submission ([^\s;]+)', index).group(1)
        first = re.search(r'sample__left: failed \(historical\); submission ([^\s;]+)', index).group(1)
        session = self.terminal('--file', alternate, 'status', 'sample', env=env, size=(240, 40))
        session.wait_for('3/3')
        checkpoint = session.send('\r')
        session.wait_for('Targets completed:', after=checkpoint)
        checkpoint = session.send('j\r')
        session.wait_for('Observed state:', after=checkpoint)

        def check_streams(submission, prefix, state_label):
            stdout, stderr = get_log_paths(self.work, submission)
            for path, keys, options, marker in ((stdout, '\r', (), prefix + '_OUT'),
                                                (stderr, 'j\r', ('--stderr',), prefix + '_ERR')):
                output = self.cli('--file', alternate, 'logs', submission, *options, '--no-pager')
                self.assertIn(marker, output.splitlines())
                checkpoint = session.send(keys)
                session.wait_for(marker, after=checkpoint)
                session.wait_for(str(path), after=checkpoint)
                checkpoint = session.send('\x1b')
                session.wait_for(state_label, after=checkpoint)

        check_streams(current, 'RETRY', 'Observed state:')
        checkpoint = session.send('\x1b')
        session.wait_for(first, after=checkpoint)
        # History order depends on the generated Submission identities.
        rows = list(dict.fromkeys(re.findall(r'Earlier submission\s+\w+\s+(\w+)', session.text)))
        checkpoint = session.send('\t' + 'j' * rows.index(first) + '\r')
        session.wait_for('Recorded state:', after=checkpoint)
        check_streams(first, 'FIRST', 'Recorded state:')
        checkpoint = session.send('\r')
        session.wait_for('FIRST_ERR', after=checkpoint)
        stderr = get_log_paths(self.work, first)[1]
        with stderr.open('a') as stream:
            stream.write('RELOADED_FIRST_ERR\n')
        checkpoint = session.send('u')
        session.wait_for('RELOADED_FIRST_ERR', after=checkpoint)
        checkpoint = session.send('F')
        session.wait_for('(live)', after=checkpoint)
        with stderr.open('a') as stream:
            stream.write('FOLLOWED_FIRST_ERR\n')
        session.wait_for('FOLLOWED_FIRST_ERR', after=checkpoint)
        foreign = get_log_paths(alternate.parent, first)[1]
        foreign.parent.mkdir(parents=True, exist_ok=True)
        foreign.write_text('FOREIGN_ERR\n')
        checkpoint = len(session.output)
        stderr.unlink()
        session.wait_for('No stderr log available.', after=checkpoint)
        missing = self.cli_result('--file', alternate, 'logs', first, '--stderr', '--no-pager', success=False)
        self.assertIn(str(stderr), missing.stderr)
        self.assertNotIn('FOREIGN_ERR', session.text)
        session.send('q')
        self.assertEqual(session.finish(), 0, session.text)

    def test_stream_history_and_paging_keys_do_not_reinspect_the_workflow(self):
        self.configure_workflow(left_command=("for i in $(seq 1 500); do printf 'TTYLINE %04d\\n' \"$i\"; done; "
                                               'echo TTYOUT; echo TTYERR >&2; printf left > same.txt'))
        self.run_complete()
        workflow = self.work / 'workflow.py'
        workflow.write_text(workflow.read_text() +
                            "\nwith open('tty-log-imports', 'a') as stream: stream.write('import\\n')\n")
        session = self.terminal('-b', 'recovery_fixture', 'status', 'sample', '--details',
                                env=self.inject(record_status=True), size=(120, 40))
        session.wait_for('3/3')
        observations = (self.work / 'backend-observations.jsonl').read_bytes()
        checkpoint = session.send('\x1b[B' * 2 + 'l')
        session.wait_for('Choose log stream', after=checkpoint)
        checkpoint = session.send('\r')
        session.wait_for('TTYOUT', after=checkpoint)
        path = get_log_paths(self.work, 'sample__left')[0].resolve()
        with path.open('a') as stream:
            stream.write('APPENDED_BY_TEST\n')
        checkpoint = session.send('u')
        session.wait_for('APPENDED_BY_TEST', after=checkpoint)
        checkpoint = session.send('\x1b[H')
        session.wait_for('Showing first 200 lines.', after=checkpoint)
        checkpoint = session.send('\x1b[F')
        session.wait_for('APPENDED_BY_TEST', after=checkpoint)
        checkpoint = session.send('\x1b')
        session.wait_for('Selected Tasks', after=checkpoint)
        checkpoint = session.send('l')
        session.wait_for('Choose log stream', after=checkpoint)
        checkpoint = session.send('\x1b[B\r')
        session.wait_for('TTYERR', after=checkpoint)
        checkpoint = session.send('\x1b')
        session.wait_for('Selected Tasks', after=checkpoint)
        checkpoint = session.send('\x1b[H\r')
        session.wait_for('No earlier submissions.', after=checkpoint)
        session.wait_for('Recorded evidence', after=checkpoint)
        self.assertEqual((self.work / 'tty-log-imports').read_text(), 'import\n')
        self.assertEqual((self.work / 'backend-observations.jsonl').read_bytes(), observations)
        session.send('q')
        self.assertEqual(session.finish(), 0, session.text)
        self.assertIn(b'\x1b[?1049l', session.output)

    def test_status_refresh_keeps_retired_log_then_returns_from_removed_task_to_groups(self):
        self.configure_workflow(left_command='echo ORIGINAL_STREAM; printf left > same.txt')
        self.run_complete()
        session = self.terminal('status', size=(120, 40))
        session.wait_for('sample')
        for expected in ('Instance', 'Targets completed:'):
            checkpoint = session.send('\r')
            session.wait_for(expected, after=checkpoint)
        checkpoint = session.send('\x1b[Bl')
        session.wait_for('Choose log stream', after=checkpoint)
        checkpoint = session.send('\r')
        session.wait_for('ORIGINAL_STREAM', after=checkpoint)
        workflow = self.work / 'workflow.py'
        workflow.write_text(workflow.read_text().replace('ORIGINAL_STREAM', 'NEW_STREAM'))
        self.cli('run', '--force')
        self.finish()
        checkpoint = session.send('r')
        session.wait_for('Current submission changed', after=checkpoint)
        self.assertNotIn('NEW_STREAM', session.output[checkpoint:].decode(errors='replace'))
        workflow.write_text('from gwflow import Workflow\ngwf = Workflow()\n')
        checkpoint = session.send('r')
        session.wait_for('Task no longer in the refreshed selection', after=checkpoint)
        checkpoint = session.send('\x1b')
        session.wait_for('Showing 0 of 0 selected Tasks', after=checkpoint)
        session.send('q')
        self.assertEqual(session.finish(), 0, session.text)

    def test_quit_reaps_a_log_reader_blocked_in_a_real_file_read(self):
        self.configure_workflow(left_command='echo BLOCKED_FILE_CONTENT; printf left > same.txt')
        self.run_complete()
        preload = tempfile.TemporaryDirectory(prefix='gwflow-log-preload-')
        self.addCleanup(preload.cleanup)
        library = Path(preload.name) / 'probe.so'
        compiled = subprocess.run(['cc', '-shared', '-fPIC', '-O2', '-Wall', '-Wextra', '-o', str(library),
                                   str(FIXTURES / 'log_read_probe.c'), '-ldl'], capture_output=True, text=True)
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        gate, started = self.work / 'read-gate', self.work / 'read-started'
        gate.touch()
        path = get_log_paths(self.work, 'sample__left')[0].resolve()
        session = self.terminal('status', 'sample', '--details', size=(120, 40), env={
            'LD_PRELOAD': str(library) + ' ' + os.environ.get('LD_PRELOAD', ''),
            'GWFLOW_LOG_READ_PATH': str(path), 'GWFLOW_LOG_READ_GATE': str(gate),
            'GWFLOW_LOG_READ_STARTED': str(started),
        })
        session.wait_for('3/3')
        checkpoint = session.send('\x1b[B' * 2 + 'l')
        session.wait_for('Choose log stream', after=checkpoint)
        checkpoint = session.send('\r')
        session.wait_for('Reading log...', after=checkpoint)
        self.wait_for(started.exists)
        pid = int(started.read_text())
        self.assertTrue(Path(f'/proc/{pid}').exists())
        session.send('q')
        self.assertEqual(session.finish(), 0, session.text)
        self.assertFalse(Path(f'/proc/{pid}').exists())
        self.assertIn(b'\x1b[?1049l', session.output)
