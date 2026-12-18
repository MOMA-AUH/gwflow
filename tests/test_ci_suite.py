"""CI suite records cannot lose tests, change runtimes, or accept partial success."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
import venv

from ci_suite import cases, check_runtime, verify_record
from conda_runtime import host_platform
import test_conda_runtime


def runtime_fixture(case, source=None):
    fixture = test_conda_runtime.CondaRuntimeTests()
    fixture.setUp()
    case.addCleanup(fixture.doCleanups)
    fixture.prefix = fixture.prefix.resolve()
    for name, version, build, checksum in (("python", "3.12.14", "h123_0", "1" * 64),
                                            ("libnative", "2.0", "h456_3", "2" * 64)):
        fixture.package(name, version, build, host_platform(),
                        f"https://packages.example/{host_platform()}/{name}-{version}-{build}.conda", checksum)
    if source is not None:
        packages = source / "tests/fixtures/packaged_tasks/packages"
        shutil.copytree(test_conda_runtime.ROOT / "tests/fixtures/packaged_tasks/packages", packages,
                        ignore=shutil.ignore_patterns("__pycache__", "*.egg-info", "build"))
        for args in (("init", "-q"), ("add", "."),
                     ("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "-qm", "fixtures")):
            subprocess.run(["git", *args], cwd=source, check=True, capture_output=True)
        fixture.command("capture", "--prefix", str(fixture.prefix), "--artifact", str(fixture.artifact),
                        "--source", str(source), "--output", str(fixture.bundle))
    return fixture


class CiSuiteTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="gwflow-ci-suites-")
        self.addCleanup(temporary.cleanup)
        self.python = Path(sys.executable)
        self.root = Path(temporary.name)
        self.tests = self.root / "tests"
        self.tests.mkdir()
        self.mapping = self.tests / "ci_suites.toml"
        self.mapping.write_text(
            'composite = ["test_pair"]\n'
            'status = ["test_views", "test_cli"]\n'
            'execution = ["test_jobs"]\n'
            'storage = ["test_cleanup"]\n'
            'planning = ["test_inputs"]\n')
        for module in ("pair", "views", "cli", "jobs", "cleanup", "inputs"):
            (self.tests / f"test_{module}.py").write_text(
                "import unittest\nclass Case(unittest.TestCase):\n    def test_one(self): print(__name__)\n")

    def prepare_runtime(self):
        fixture = runtime_fixture(self, self.root)
        venv.EnvBuilder(symlinks=True).create(fixture.prefix)
        self.python = fixture.prefix / "bin/python"
        self.runtime = ["--prefix", fixture.prefix, "--bundle", fixture.bundle, "--conda", fixture.conda]
        self.records = self.root / "records"

    def command(self, *args, success=True):
        result = subprocess.run([self.python, "-B", str(Path(__file__).with_name("ci_suite.py")),
                                 *args, "--source", str(self.root)],
                                capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode == 0, success, result.stdout + result.stderr)
        return result

    def test_named_suite_inherits_new_cases_and_sequential_run_preserves_discovery_order(self):
        with (self.tests / "test_cli.py").open("a") as stream:
            stream.write("    def test_two(self): print(__name__)\n")
        for options, modules in ((["--theme", "status"], ["cli", "cli", "views"]),
                                 ([], ["cleanup", "cli", "cli", "inputs", "jobs", "pair", "views"])):
            with self.subTest(options=options):
                result = self.command("local", *options)
                self.assertEqual(result.stdout.splitlines(), ["test_" + name for name in modules])

    def test_invalid_assignments_block_even_an_unaffected_theme(self):
        original = self.mapping.read_text()
        for before, after, problem in (
            ('"test_views", ', '', 'unassigned'),
            ('"test_views"', '"test_views", "test_unknown"', 'unknown'),
            ('"test_views"', '"test_views", "test_jobs"', 'duplicate'),
            ('"test_jobs"', '"test_jobs", "test_jobs"', 'duplicate'),
            ('"test_jobs"', '', 'empty'),
            ('execution', 'extra', 'themes'),
        ):
            with self.subTest(problem=problem):
                self.mapping.write_text(original.replace(before, after))
                result = self.command("local", "--theme", "planning", success=False)
                self.assertIn(problem, result.stderr)

    def test_runner_records_passes_and_rejects_failures_skips_and_discovery_errors(self):
        self.prepare_runtime()
        output = self.records / "conda-suite-execution/suite.json"
        for outcome, body in (("pass", "self.assertTrue(True)"), ("fail", "self.fail('controlled failure')"),
                              ("skip", "self.skipTest('controlled skip')"), ("discovery", "invalid Python :")):
            with self.subTest(outcome=outcome):
                output.unlink(missing_ok=True)
                (self.tests / "test_jobs.py").write_text(
                    "import unittest\nclass Probe(unittest.TestCase):\n    def test_probe(self):\n        " + body + "\n")
                self.command("run", *self.runtime, "--theme", "execution", "--output", output, success=outcome == "pass")
                if outcome == "discovery":
                    self.assertFalse(output.exists())
                    continue
                record = json.loads(output.read_text())
                self.assertEqual(record["theme"], "execution")
                self.assertEqual(record["run"], 1)
                self.assertEqual(record["tests"], ["test_jobs.Probe.test_probe"])
                self.assertEqual(record["timings"][0]["test"], record["tests"][0])
                self.assertGreaterEqual(record["timings"][0]["seconds"], 0)
                self.assertEqual(record["timings"][0]["outcome"],
                                 {"pass": "passed", "fail": "failed", "skip": "skipped"}[outcome])
                self.assertEqual(record["skipped"], int(outcome == "skip"))
                self.assertEqual(record["status"], "passed" if outcome == "pass" else "failed")
                self.assertIn("manifest", record["runtime"])

    def run_themes(self):
        self.prepare_runtime()
        for theme in ("composite", "status", "execution", "storage", "planning"):
            output = self.records / f"conda-suite-{theme}/suite.json"
            self.command("run", *self.runtime, "--theme", theme, "--output", output)
        self.summary = self.root / "suite.json"

    def verify(self, success=True):
        self.summary.unlink(missing_ok=True)
        result = self.command("verify", *self.runtime, "--records", self.records, "--output", self.summary,
                              success=success)
        self.assertEqual(self.summary.exists(), success)
        return result

    def test_verified_summary_covers_independent_sequential_discovery(self):
        self.run_themes()
        self.verify()
        summary = json.loads(self.summary.read_text())
        expected = [f"test_{module}.Case.test_one" for module in ("cleanup", "cli", "inputs", "jobs", "pair", "views")]
        self.assertEqual(summary["tests"], expected)
        self.assertCountEqual([row["test"] for row in summary["timings"]], expected)
        self.assertEqual(summary["run"], 6)
        self.assertEqual(summary["skipped"], 0)
        self.assertEqual(summary["status"], "passed")
        self.assertIn("source_commit", summary["runtime"])
        with (self.tests / "test_jobs.py").open("a") as stream:
            stream.write("    def test_added(self): pass\n")
        self.verify(success=False)

    def test_aggregate_requires_exactly_one_record_for_every_expected_theme(self):
        self.run_themes()
        path = self.records / "conda-suite-planning/suite.json"
        original = json.loads(path.read_text())
        path.unlink()
        self.verify(success=False)
        for theme in ("unexpected", "storage"):
            with self.subTest(theme=theme):
                path.write_text(json.dumps({**original, "theme": theme}))
                self.verify(success=False)
        path.write_text(json.dumps(original))
        for extra in ("conda-suite-extra/suite.json", "conda-suite-planning/duplicate.json"):
            with self.subTest(extra=extra):
                duplicate = self.records / extra
                duplicate.parent.mkdir(exist_ok=True)
                shutil.copyfile(path, duplicate)
                self.verify(success=False)
                duplicate.unlink()
                if duplicate.parent != path.parent:
                    duplicate.parent.rmdir()

    def test_incomplete_failed_skipped_or_changed_suite_is_rejected(self):
        self.run_themes()
        path = self.records / "conda-suite-status/suite.json"
        original = json.loads(path.read_text())
        first = original["tests"][0]
        timing = original["timings"][0]
        for changes in (
            {"status": "failed"}, {"status": "cancelled"}, {"status": "skipped"},
            {"run": 1}, {"skipped": 1},
            {"tests": [first]}, {"tests": [first, first]}, {"tests": [first, "unknown"]},
            {"timings": [timing]}, {"timings": [timing, timing]},
            {"timings": [{**timing, "seconds": -1}, original["timings"][1]]},
            {"timings": [{**timing, "outcome": "failed"}, original["timings"][1]]},
            {"runtime": {**original["runtime"], "schema_version": True}},
            *({"runtime": {**original["runtime"], field: "changed"}}
              for field in ("artifact", "manifest", "source_commit", "fixtures", "fixture_versions")),
        ):
            with self.subTest(changes=changes):
                path.write_text(json.dumps({**original, **changes}))
                self.verify(success=False)
        path.write_text('{"status":"failed",' + json.dumps(original)[1:])
        self.verify(success=False)

    def test_equal_counts_and_full_combined_inventory_cannot_hide_swapped_tests(self):
        self.run_themes()
        paths = [self.records / f"conda-suite-{theme}/suite.json" for theme in ("storage", "planning")]
        first, second = [json.loads(path.read_text()) for path in paths]
        for field in ("tests", "timings"):
            first[field], second[field] = second[field], first[field]
        paths[0].write_text(json.dumps(first))
        paths[1].write_text(json.dumps(second))
        self.verify(success=False)

    def test_duplicate_discovered_ids_across_themes_cannot_qualify(self):
        self.run_themes()
        with (self.tests / "test_jobs.py").open("a") as stream:
            stream.write("    def id(self): return 'test_pair.Case.test_one'\n")
        path = self.records / "conda-suite-execution/suite.json"
        path.write_text(path.read_text().replace("test_jobs.Case", "test_pair.Case"))
        self.verify(success=False)

    def fixture(self):
        class Case(unittest.TestCase):
            def __init__(self, index):
                super().__init__("runTest")
                self.index = index

            def id(self):
                return f"fixture.Case.test_{self.index}"

        tests = [Case(index) for index in range(80)]
        identity = {"schema_version": 1, "source_commit": "a" * 40, "manifest": {"sha256": "b" * 64}}
        record = {"status": "passed", "runtime": identity,
                  "timings": [{"test": test.id(), "seconds": 0.1, "outcome": "passed"} for test in tests],
                  "tests": [test.id() for test in tests], "run": len(tests), "skipped": 0}
        return tests, identity, record

    def test_complete_nested_suite_preserves_each_discovered_case(self):
        tests, identity, record = self.fixture()
        nested = unittest.TestSuite([unittest.TestSuite(tests[:30]), unittest.TestSuite(tests[30:])])
        self.assertEqual(list(cases(nested)), tests)
        verify_record(tests, record, identity)

    def test_runtime_transfer_checks_source_manifest_and_installed_bytes(self):
        fixture = runtime_fixture(self)
        fixture.capture()
        source = Path(__file__).resolve().parents[1]
        identity = check_runtime(str(fixture.conda), fixture.bundle, fixture.prefix, source)
        self.assertEqual(identity["artifact"], json.loads((fixture.bundle / "runtime.json").read_text())["artifact"])
        record_path = fixture.bundle / "runtime.json"
        original = record_path.read_text()
        record = json.loads(original)
        record["source_commit"] = "b" * 40
        record_path.write_text(json.dumps(record))
        with self.assertRaisesRegex(ValueError, "differs from the shared build"):
            check_runtime(str(fixture.conda), fixture.bundle, fixture.prefix, source)
        record_path.write_text(original)
        (fixture.prefix / "lib/gwflow.payload").write_text("changed installed package")
        with self.assertRaises(ValueError):
            check_runtime(str(fixture.conda), fixture.bundle, fixture.prefix, source)

    def test_fixture_installation_preserves_the_checked_out_container_inputs(self):
        source = self.root
        fixture = runtime_fixture(self, source)
        packages = source / "tests/fixtures/packaged_tasks/packages"
        probe = fixture.root / "python-probe"
        probe.write_text("#!" + sys.executable + "\n"
                         "import json,pathlib,sys,tomllib\n"
                         "prefix=pathlib.Path(__file__).resolve().parents[1]\n"
                         "assert sys.argv[1:5]==['-m','pip','install','--no-deps'],sys.argv\n"
                         "projects=[]\n"
                         "for value in sys.argv[5:]:\n"
                         "    package=pathlib.Path(value)\n"
                         "    (package/'generated.egg-info').mkdir()\n"
                         "    project=tomllib.loads((package/'pyproject.toml').read_text())['project']\n"
                         "    projects.append({'name':project['name'],'version':project['version'],'channel':'pypi'})\n"
                         "(prefix/'extra-packages.json').write_text(json.dumps(projects))\n")
        probe.chmod(0o755)
        target = fixture.root / "installed"
        environment = {**fixture.environment, "GWFLOW_CONDA_PROBE": str(probe)}
        result = subprocess.run([sys.executable, str(Path(__file__).with_name("ci_suite.py")), "install",
                                 "--conda", str(fixture.conda), "--bundle", str(fixture.bundle),
                                 "--source", str(source), "--prefix", str(target)],
                                env=environment, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        generated = subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard"], cwd=source, text=True)
        self.assertEqual(generated, "")
        self.assertEqual(list(packages.rglob("*.egg-info")), [])
