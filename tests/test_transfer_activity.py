"""Late scheduler changes while a Completion owns a retained-set replacement."""

import json
import shlex
import shutil

from gwf import Target
from gwf.backends.local import Client, get_socket_path
from gwf.log_storage import get_log_paths

from support import FIXTURES, LocalBackendTestCase
import test_managed_recovery
import test_storage
import test_transfer


class TransferActivityTests(LocalBackendTestCase):
    workers = 1
    configure_workflow = test_storage.StoragePlacementTests.configure_workflow
    assert_results = test_storage.StoragePlacementTests.assert_results
    add_consumer = test_transfer.TransferRecoveryTests.add_consumer
    slurm_environment = test_managed_recovery.ManagedCoordinationTests.slurm_environment

    def setUp(self):
        super().setUp()
        self.env = self.slurm_environment()
        self.stop_worker(self.worker)
        self.worker = self.start_worker(env=self.env)
        self.add_consumer()

    def attempt(self):
        result = self.cli_result('-b', 'slurm', 'status', 'a', '--json', env=self.env)
        return json.loads(result.stdout)['tasks'][0]['attempt_id']

    def check_replacement(self, *, repair, backend, uncertain, blocking_job="c__gwflow_prepare"):
        # A normal committed Repair starts with a successful consumer. For a
        # resumed transfer, interrupt the original Completion after installation.
        original_env = self.env
        if not repair:
            shutil.copy(FIXTURES / 'job_fault.py', self.work)
            (self.work / 'job-fault.json').write_text(json.dumps({
                'gate_after_manifest': True, 'crash_after_results_install': True}))
            original_env = {**self.env, 'GWFLOW_TEST_SLURM_JOB_FAULT': 'a__gwflow_complete'}
        try:
            # This history needs a bound consumer before the original transfer
            # is interrupted. Admit all six jobs while the producer can still finish.
            receipt = self.cli('-b', 'slurm', 'run', env=original_env)
            self.assertIn('Submitted 6 jobs across 2 Tasks', receipt)
            if not repair:
                self.wait_for((self.work / 'manifest-held').exists)
        finally:
            if not repair:
                (self.work / 'manifest-release').touch()
        self.settle()
        if not repair:
            (self.work / 'manifest-release').unlink()
            (self.work / 'manifest-held').unlink()
        before = self.attempt()
        jobs = list(map(json.loads, (self.work / 'slurm-submitted.jsonl').read_text().splitlines()))
        observed = next(job for job in jobs if job['name'].startswith(blocking_job + '__'))
        workflow = self.work / 'workflow.py'
        workflow.write_text(workflow.read_text().split('from gwflow import shell')[0])
        result = self.work / 'results/samples/a/report'
        identity = result.stat().st_ino
        retained = result / 'renamed.txt'
        retained.write_text('damaged retained set')
        source = next((self.work / 'work/a').rglob('committed/nested/one.txt'))
        expected_trace = ['compute', 'consumer'] if repair else ['compute']
        action = 'Repair' if repair else 'Finish'
        self.assertRegex(self.cli('-b', backend, 'run', 'a', '--dry-run', env=self.env), rf'Task a\s+{action}\s+')

        # Hold the only worker slot until the frontend has admitted the new
        # Completion. Both scheduler selections then exercise real worker I/O.
        release = self.work / 'release-slot'
        command = f'while [ ! -e {shlex.quote(str(release))} ]; do sleep 0.025; done'
        with Client.connect(get_socket_path(self.work)) as client:
            client.submit(Target('hold_slot', [], [], {}, working_dir=str(self.work), spec=command), deps=[])
        admission_env = self.env
        gate = 'installation' if repair else 'manifest'
        if backend == 'slurm':
            shutil.copy(FIXTURES / 'job_fault.py', self.work)
            option = 'gate_after_installation_intent' if repair else 'gate_after_manifest'
            (self.work / 'job-fault.json').write_text(json.dumps({option: True}))
            admission_env = {**self.env, 'GWFLOW_TEST_SLURM_JOB_FAULT': 'a__gwflow_complete'}
        try:
            receipt = self.cli('-b', backend, 'run', 'a', '--details', env=admission_env)
            self.assertIn('a__gwflow_complete: confirmed submitted', receipt)
            self.assertEqual(receipt.count(': confirmed submitted'), 1)
            if backend == 'slurm':
                release.touch()
                self.wait_for((self.work / (gate + '-held')).exists)
            overrides = self.work / 'slurm-observations.json'
            live = {'name': observed['name'], 'state': 'RUNNING'}
            accounting = {'name': 'different-submission', 'state': 'COMPLETED'} if uncertain else live
            overrides.write_text(json.dumps({'squeue': {observed['id']: live}, 'sacct': {observed['id']: accounting}}))
        finally:
            (self.work / (gate + '-release')).touch()
            release.touch()
        self.settle()
        self.assertEqual(retained.read_text(), 'damaged retained set')
        self.assertEqual(result.stat().st_ino, identity)
        self.assertEqual((result / 'nested/two.txt').read_text(), 'second')
        self.assertEqual(source.read_text(), 'first')
        self.assertEqual((self.work / 'trace').read_text().splitlines(), expected_trace)
        _, stderr = get_log_paths(self.work, 'a__gwflow_complete')
        error = stderr.read_text()
        if blocking_job.startswith('c__'):
            self.assertIn('Active consumers block replacement: c', error)
        else:
            self.assertIn('Unresolved or active work blocks replacement', error)
        if uncertain or blocking_job.startswith('a__'):
            self.assertIn(observed['name'], error)
        overrides.unlink()
        self.assertEqual(self.attempt(), before)
        self.assertRegex(self.cli('-b', backend, 'run', 'a', '--dry-run', env=self.env), r'Task a\s+Finish\s+')
        retry = self.cli('-b', backend, 'run', 'a', '--details', env=self.env)
        self.assertIn('a__gwflow_complete: confirmed submitted', retry)
        self.assertEqual(retry.count(': confirmed submitted'), 1)
        self.settle()
        self.assert_results(result)
        self.assertEqual(self.attempt(), before)
        self.assertEqual(source.read_text(), 'first')
        self.assertEqual((self.work / 'trace').read_text().splitlines(), expected_trace)
        self.assertRegex(self.cli('-b', backend, 'run', 'a', '--dry-run', env=self.env), r'Task a\s+Reuse\s+')

    def test_slurm_repair_preserves_results_for_late_active_consumer(self):
        self.check_replacement(repair=True, backend='slurm', uncertain=False)

    def test_local_repair_preserves_results_for_late_unresolved_consumer(self):
        self.check_replacement(repair=True, backend='local', uncertain=True)

    def test_local_transfer_preserves_results_for_late_active_consumer(self):
        self.check_replacement(repair=False, backend='local', uncertain=False)

    def test_slurm_transfer_preserves_results_for_late_unresolved_consumer(self):
        self.check_replacement(repair=False, backend='slurm', uncertain=True)

    def test_repair_keeps_earlier_producer_completion_as_a_blocker(self):
        self.check_replacement(repair=True, backend='slurm', uncertain=False, blocking_job='a__gwflow_complete')

    def queued_consumer(self, *, changed_state=None, changed_dependency=None, change_job="c__gwflow_prepare", supplied_dependency=False):
        self.cli('-b', 'slurm', 'run', 'a', env=self.env)
        self.settle()
        before = self.attempt()
        if supplied_dependency:
            earlier = list(map(json.loads, (self.work / 'slurm-submitted.jsonl').read_text().splitlines()))
            previous = next(job for job in earlier if job['name'].startswith('a__gwflow_complete__'))
            workflow = self.work / 'workflow.py'
            workflow.write_text(workflow.read_text().replace('Workflow()',
                "Workflow(preparation_defaults={'slurm_args': ['--dependency=afterok:" + previous['id'] + "']})"))
        result = self.work / 'results/samples/a/report'
        (result / 'renamed.txt').write_text('damaged before Repair')
        shutil.copy(FIXTURES / 'job_fault.py', self.work)
        (self.work / 'job-fault.json').write_text(json.dumps({'gate_after_manifest': True}))
        try:
            self.cli('-b', 'slurm', 'run', env={**self.env, 'GWFLOW_TEST_SLURM_JOB_FAULT': 'a__gwflow_complete'})
            self.wait_for((self.work / 'manifest-held').exists)
            jobs = list(map(json.loads, (self.work / 'slurm-submitted.jsonl').read_text().splitlines()))
            completion = [job for job in jobs if job['name'].startswith('a__gwflow_complete__')][-1]
            preparation = next(job for job in jobs if job['name'].startswith('c__gwflow_prepare__'))
            dependencies = [arg for arg in preparation['args'] if arg.startswith('--dependency=')]
            expected = previous if supplied_dependency else completion
            self.assertEqual(dependencies[-1], '--dependency=afterok:' + expected['id'])
            self.assertFalse((self.work / 'results/c').exists())
            if changed_state or changed_dependency:
                observed = next(job for job in jobs if job['name'].startswith(change_job + '__'))
                change = {'reported_state': changed_state} if changed_state else {'dependency': changed_dependency}
                (self.work / 'slurm-observations.json').write_text(json.dumps({
                    'squeue': {observed['id']: {'state': 'PENDING', **change}}}))
        finally:
            (self.work / 'manifest-release').touch()
        if changed_state or changed_dependency or supplied_dependency:
            self.settle()
            self.assertEqual((result / 'renamed.txt').read_text(), 'damaged before Repair')
            _, stderr = get_log_paths(self.work, 'a__gwflow_complete')
            self.assertIn('Active consumers block replacement: c', stderr.read_text())
            return
        self.finish()
        self.assert_results(result)
        self.assertEqual(self.attempt(), before)
        self.assertEqual((self.work / 'results/c/joined.txt').read_text(), 'firstsecond')
        self.assertEqual((self.work / 'trace').read_text().splitlines(), ['compute', 'consumer'])

    def test_consumers_queued_behind_the_installing_completion_can_run_after_it(self):
        self.queued_consumer()

    def test_consumer_staging_out_is_not_waiting_for_installation(self):
        # gwf groups Slurm staging-out with submitted jobs, but this consumer
        # already has an allocation. Its former dependency cannot excuse it.
        self.queued_consumer(changed_state='SO')

    def test_pending_consumer_without_remaining_dependency_protects_results(self):
        self.queued_consumer(changed_dependency='(null)')

    def test_pending_consumer_with_changed_indirect_dependency_protects_results(self):
        self.queued_consumer(changed_dependency='afterok:99999(unfulfilled)', change_job='c__join')

    def test_conflicting_slurm_option_keeps_its_effective_dependency_and_protects_results(self):
        self.queued_consumer(supplied_dependency=True)

    def storage_change_during_query(self, *, change_input):
        workflow = self.work / 'workflow.py'
        workflow.write_text(workflow.read_text().replace('empty_task(inputs=[])', "empty_task(inputs=['input.txt'])", 1))
        self.cli('-b', 'slurm', 'run', 'a', env=self.env)
        self.settle()
        before = self.attempt()
        result = self.work / 'results/samples/a/report'
        identity = result.stat().st_ino
        (result / 'renamed.txt').write_text('damaged before Repair')
        (self.work / 'hold-installation-query').touch()
        try:
            self.cli('-b', 'slurm', 'run', 'a', env=self.env)
            self.wait_for((self.work / 'installation-query-held').exists)
            if change_input:
                source = self.work / 'input.txt'
            else:
                source, = (self.work / '.gwf/gwflow/staging').rglob('renamed.txt')
            offline = source.with_suffix('.offline')
            source.rename(offline)
        finally:
            (self.work / 'release-installation-query').touch()
        self.settle()
        self.assertEqual((result / 'renamed.txt').read_text(), 'damaged before Repair')
        self.assertEqual(result.stat().st_ino, identity)
        self.assertEqual((result / 'nested/two.txt').read_text(), 'second')
        offline.rename(source)
        self.cli('-b', 'slurm', 'run', 'a', env=self.env)
        self.settle()
        self.assert_results(result)
        self.assertEqual(self.attempt(), before)
        self.assertEqual((self.work / 'trace').read_text().splitlines(), ['compute'])

    def test_prepared_file_offline_during_query_keeps_installed_set(self):
        self.storage_change_during_query(change_input=False)

    def test_input_offline_during_query_keeps_installed_set(self):
        self.storage_change_during_query(change_input=True)
