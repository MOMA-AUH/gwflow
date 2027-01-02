"""Installing gwflow must preserve ordinary gwf command behavior."""

import re

from gwf.backends.local import Client, get_socket_path

from support import GWF, LocalBackendTestCase


class PlainWorkflowTests(LocalBackendTestCase):
    executable = GWF

    def configure_workflow(self, **options):
        (self.work / "workflow.py").write_text(
            "from pathlib import Path\n"
            "from gwf import Workflow\n"
            "with Path('loads.txt').open('a') as stream: stream.write('loaded\\n')\n"
            "gwf = Workflow()\n"
            "gwf.target('selected', inputs=[], outputs=['selected.txt']) << 'echo log-message; touch selected.txt'\n"
            "gwf.target('other', inputs=[], outputs=['other.txt']) << 'touch other.txt'\n"
        )

    def test_run_loads_once_preserves_selection_and_logs(self):
        output = self.cli("run", "selected")
        self.finish()
        self.assertEqual((self.work / "loads.txt").read_text(), "loaded\n")
        self.assertIn("Submitted target selected", output)
        self.assertNotIn("Submitted target other", output)
        self.assertTrue((self.work / "selected.txt").exists())
        self.assertFalse((self.work / "other.txt").exists())
        self.assertIn("log-message", self.cli("logs", "selected", "--no-pager"))

    def test_status_formats_load_once(self):
        for output_format in ("default", "summary", "grouped"):
            with self.subTest(output_format=output_format):
                (self.work / "loads.txt").unlink(missing_ok=True)
                self.cli("status", "--format", output_format)
                self.assertEqual((self.work / "loads.txt").read_text(), "loaded\n")

    def test_status_preserves_target_formats_patterns_groups_endpoints_and_states(self):
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text() +
                            "gwf.targets['selected'].group = 'analysis'\n"
                            "gwf.targets['other'].group = 'auxiliary'\n"
                            "gwf.target('consumer', inputs=['selected.txt'], outputs=['consumer.txt'], "
                            "group='analysis') << 'touch consumer.txt'\n")
        self.cli("run", "selected")
        self.finish()
        default = self.cli_result("status", "--format", "default").stdout
        self.assertEqual(default, self.cli_result("status").stdout)
        with Client.connect(get_socket_path(self.work)) as client:
            job_id, = client.status()
        self.assertRegex(default, rf"selected\s+completed \(id: {re.escape(job_id)}\)")
        self.assertRegex(default, r"consumer\s+shouldrun \(id: none\)")
        for options, expected in (
            (("sel*",), {"selected"}),
            (("--group", "anal*"), {"selected", "consumer"}),
            (("--endpoints",), {"other", "consumer"}),
            (("--status", "completed"), {"selected"}),
            (("--status", "shouldrun"), {"other", "consumer"}),
            (("--group", "anal*", "--endpoints", "--status", "shouldrun"), {"consumer"}),
        ):
            with self.subTest(options=options):
                output = self.cli_result("status", *options).stdout
                names = re.findall(r"^\S+ (\S+)\s+(?:completed|shouldrun) \(id: [^)]+\)$", output, re.MULTILINE)
                self.assertEqual(set(names), expected)
                self.assertNotIn("Task status", output)
                self.assertNotIn("Targets completed", output)
        summary = self.cli_result("status", "--format", "summary").stdout
        self.assertRegex(summary, r"completed\s+1")
        self.assertRegex(summary, r"shouldrun\s+2")
        grouped = self.cli_result("status", "--format", "grouped").stdout
        self.assertRegex(grouped, r"analysis\s+1 shouldrun\s+.*1 completed")
        self.assertRegex(grouped, r"auxiliary\s+1 shouldrun\s+.*0 completed")

    def test_generic_clean_and_touch_still_work(self):
        self.cli("touch", "selected")
        self.assertFalse((self.work / "selected.txt").exists())
        self.cli("touch", "--create-missing", "selected")
        self.assertTrue((self.work / "selected.txt").exists())
        self.assertNoSubmissions(self.cli("run", "selected"))
        self.cli("clean", "--all", "--force", "selected")
        self.assertFalse((self.work / "selected.txt").exists())

    def test_dry_run_and_force_are_unchanged(self):
        self.assertIn("Would submit selected", self.cli("run", "selected", "--dry-run"))
        self.assertFalse((self.work / "selected.txt").exists())
        self.cli("run", "selected")
        self.finish()
        self.assertIn("Submitted target selected", self.cli("run", "selected", "--force"))

    def test_ordinary_command_tracking_remains_optional(self):
        self.cli("run", "selected")
        self.finish()
        workflow = self.work / "workflow.py"
        workflow.write_text(workflow.read_text().replace("echo log-message", "echo changed-command"))
        self.assertNoSubmissions(self.cli("run", "selected"))
        self.configure(use_spec_hashes=False)
        self.assertNoSubmissions(self.cli("run", "selected"))
        self.assertIn("log-message", self.cli("logs", "selected", "--no-pager"))
