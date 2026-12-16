"""Exercise installed imports in fresh interpreters, before CLI registration."""

import json
import subprocess
import sys
import unittest

from gwflow.reports.command_hints import CommandHints
from gwflow.reports.task_status import blocking_detail


class ModuleBoundaryTests(unittest.TestCase):
    def assert_import_excludes(self, module, *excluded):
        output = subprocess.check_output([
            sys.executable, "-I", "-c",
            f"import sys, json, {module}\nprint(json.dumps(sorted(sys.modules)))",
        ], text=True)
        loaded = json.loads(output)
        self.assertIn(module, loaded)
        for prefix in excluded:
            with self.subTest(imported=module, excluded=prefix):
                self.assertEqual([name for name in loaded if name == prefix or name.startswith(prefix + ".")], [])

    def test_authoring_does_not_load_the_runtime(self):
        self.assert_import_excludes("gwflow", "gwflow.cli", "gwflow.inspection", "gwflow.inputs.image_cache",
                                    "gwflow.attempts", "gwflow.submissions", "gwflow.backends", "textual")

    def test_activity_can_render_without_loading_reports(self):
        self.assert_import_excludes("gwflow.display.activity", "gwflow.reports", "gwflow.planning", "gwflow.cli")

    def test_inspection_never_registers_commands_or_loads_dispatch(self):
        self.assert_import_excludes("gwflow.planning.inspection", "gwflow.execution", "gwflow.submissions.admission",
                                    "gwflow.cli", "gwflow.browser")

    def test_browser_dependencies_are_lazy(self):
        for module in ("gwflow.cli", "gwflow.browser.log_window"):
            self.assert_import_excludes(module, "gwflow.browser.app", "textual")

    def test_report_hints_do_not_require_a_click_context(self):
        hints = CommandHints(("gwflow", "--file", "my workflow.py:w", "--backend", "local", "--verbose", "info"),
                             plain=True, selectors=("sample*",))
        self.assertEqual(blocking_detail("unknown cause", hints),
                         "validation prevents proceeding; see gwflow --file 'my workflow.py:w' --backend local "
                         "--verbose info run --dry-run --details 'sample*' --plain")
        self.assertEqual(hints("recover", "sample"), [*hints.prefix, "recover", "sample"])
