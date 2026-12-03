"""Follow a local Task through installed status and wait inspections."""

import json

from support import LocalBackendTestCase
import test_fresh
import test_interactive_status
import test_wait


class WorkflowInspectionTests(LocalBackendTestCase):
    configure_workflow = test_fresh.FreshAttemptTests.configure_workflow
    gate_computation = test_wait.WaitTests.gate_computation
    start_wait = test_wait.WaitTests.start_wait
    stop_wait = test_wait.WaitTests.stop_wait
    wait_messages = test_wait.WaitTests.wait_messages
    terminal = test_interactive_status.InteractiveStatusTests.terminal

    def make_workdir(self):
        return super().make_workdir(prefix='gwflow:review-')

    def test_follow_discovered_workflow_in_directory_with_colon(self):
        self.gate_computation()
        self.check_inspections()

    def test_follow_selected_object_in_directory_with_colon(self):
        self.gate_computation()
        workflow = self.work / 'workflow.py'
        (self.work / 'selected.py').write_text(workflow.read_text() + "\nselected = gwf\ndel gwf\n")
        workflow.write_text("from gwflow import Workflow\ngwf = Workflow()\n")
        self.check_inspections('--file', 'selected.py:selected')

    def check_inspections(self, *options):
        self.cli(*options, 'run', 'a')
        process = self.start_wait(*options, 'wait', '--interval', '0.1', 'a')
        self.wait_for(lambda: 'a: running' in self.wait_messages() or process.poll() is not None)
        self.assertIn('a: running', self.wait_messages())
        before, = json.loads(self.cli_result(*options, 'status', '--json', 'a').stdout)['tasks']
        self.assertEqual((before['name'], before['state']), ('a', 'running'))
        self.assertIsNotNone(before['attempt_id'])
        self.assertRegex(self.cli(*options, 'status', '--static', 'a'), r'(?m)^.*\ba\b.*running')
        browser = self.terminal(*options, 'status', 'a')
        browser.wait_for('running')
        browser.wait_for('Showing 1 of 1 selected Tasks')
        (self.work / 'release').touch()
        self.assertEqual(process.wait(timeout=20), 0, self.wait_messages())
        self.assertIn('All awaited Task attempts are complete.', self.wait_messages())
        checkpoint = browser.send('r')
        browser.wait_for('reusable', after=checkpoint)
        browser.send('q')
        self.assertEqual(browser.finish(), 0, browser.text)
        after, = json.loads(self.cli_result(*options, 'status', '--json', 'a').stdout)['tasks']
        self.assertEqual(after['attempt_id'], before['attempt_id'])
