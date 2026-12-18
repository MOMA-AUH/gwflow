"""Run installed-package tests and verify complete, unchanged-runtime coverage."""

import argparse
from collections import Counter
import json
import math
from pathlib import Path
import shutil
import sys
import tempfile
import time
import tomllib
import unittest

from conda_runtime import capture, restore, run


IDENTITY_FIELDS = ("schema_version", "platform", "source_commit", "artifact", "manifest", "fixtures", "fixture_versions")
THEMES = ("composite", "status", "execution", "storage", "planning")


def read_record(path: Path) -> dict:
    def unique_fields(pairs):
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise ValueError(f"Duplicate evidence fields in {path}")
        return fields

    return json.loads(path.read_text(), object_pairs_hook=unique_fields)


def runtime_identity(record: dict) -> dict:
    return {field: record[field] for field in IDENTITY_FIELDS}


def check_runtime(conda: str, bundle: Path, prefix: Path, source: Path) -> dict:
    expected = read_record(bundle / "runtime.json")
    with tempfile.TemporaryDirectory(prefix="gwflow-ci-capture-") as directory:
        output = Path(directory) / "capture"
        capture(conda, prefix, bundle / expected["artifact"]["filename"], source, output)
        actual = read_record(output / "runtime.json")
    if runtime_identity(actual) != runtime_identity(expected):
        raise ValueError("CI runtime or source differs from the shared build")
    return runtime_identity(actual)


def install(conda: str, bundle: Path, prefix: Path, source: Path) -> None:
    restore(conda, bundle, prefix)
    # Package builders write metadata beside their inputs. Keep the checkout
    # unchanged so shared container fixture identities still describe it.
    with tempfile.TemporaryDirectory(prefix="gwflow-ci-fixture-install-") as directory:
        projects = []
        for name in ("summary-task", "report-task"):
            staged = Path(directory) / name
            shutil.copytree(source / "tests/fixtures/packaged_tasks/packages" / name, staged)
            projects.append(str(staged))
        run(str(prefix / "bin/python"), "-m", "pip", "install", "--no-deps", *projects, show_output=True)
    check_runtime(conda, bundle, prefix, source)


def cases(suite):
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            yield from cases(item)
        else:
            yield item


def discover(source: Path) -> list:
    loader = unittest.TestLoader()
    tests = list(cases(loader.discover(str(source / "tests"))))
    if loader.errors:
        raise ValueError("Test discovery failed: " + "\n".join(str(error) for error in loader.errors))
    return tests


def suites(source: Path, tests: list) -> dict[str, list]:
    mapping = tomllib.loads((source / "tests/ci_suites.toml").read_text())
    if set(mapping) != set(THEMES):
        raise ValueError(f"Expected exactly these themes: {THEMES}")
    for theme, modules in mapping.items():
        if not isinstance(modules, list) or not modules or not all(isinstance(m, str) for m in modules):
            raise ValueError(f"{theme} needs a non-empty list of test modules")
    discovered = {type(test).__module__ for test in tests}
    assigned = Counter(module for modules in mapping.values() for module in modules)
    duplicates = sorted(name for name, count in assigned.items() if count > 1)
    if duplicates or set(assigned) != discovered:
        raise ValueError(f"Invalid ci_suites.toml: duplicate {duplicates}, unknown {sorted(assigned.keys() - discovered)}, "
                         f"unassigned {sorted(discovered - assigned.keys())}")
    return {theme: [test for test in tests if type(test).__module__ in modules]
            for theme, modules in mapping.items()}


class TimedResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.timings = []

    def startTest(self, test):
        self.started = time.monotonic()
        self.outcome = "failed"
        super().startTest(test)

    def addSuccess(self, test):
        self.outcome = "passed"
        super().addSuccess(test)

    def addSkip(self, test, reason):
        self.outcome = "skipped"
        super().addSkip(test, reason)

    def stopTest(self, test):
        self.timings.append({"test": test.id(), "outcome": self.outcome,
                             "seconds": round(time.monotonic() - self.started, 3)})
        super().stopTest(test)


def verify_record(tests: list, record: dict, identity: dict) -> None:
    expected = Counter(test.id() for test in tests)
    if (not expected or record["status"] != "passed" or record["runtime"] != identity
            or type(record["runtime"]["schema_version"]) is not int
            or type(record["run"]) is not int or record["run"] != len(tests)
            or type(record["skipped"]) is not int or record["skipped"] != 0
            or not isinstance(record["tests"], list) or Counter(record["tests"]) != expected
            or Counter(row["test"] for row in record["timings"]) != expected):
        raise ValueError(f"Incomplete, failed, or mismatched CI suite: {record['theme']}")
    for row in record["timings"]:
        if row["outcome"] != "passed":
            raise ValueError(f"Unsuccessful test: {row['test']}")
        seconds = row["seconds"]
        if type(seconds) not in (int, float) or not math.isfinite(seconds) or seconds < 0:
            raise ValueError(f"Invalid timing for {row['test']}")


def aggregate(records: Path, tests: list, groups: dict[str, list], identity: dict) -> dict:
    if {entry.name for entry in records.iterdir()} != {f"conda-suite-{theme}" for theme in groups}:
        raise ValueError(f"Expected one Conda suite artifact per theme in {records}")
    timings = []
    for theme, selected in groups.items():
        path = records / f"conda-suite-{theme}/suite.json"
        if list(path.parent.iterdir()) != [path]:
            raise ValueError(f"Expected only {path} in the {theme} artifact")
        record = read_record(path)
        if record["theme"] != theme:
            raise ValueError(f"Wrong theme in {path}")
        verify_record(selected, record, identity)
        timings.extend(record["timings"])
    discovered = [test.id() for test in tests]
    executed = Counter(row["test"] for row in timings)
    if len(set(discovered)) != len(discovered) or executed != Counter(discovered):
        raise ValueError("Combined suite must cover each discovered test ID exactly once")
    return {"status": "passed", "runtime": identity, "tests": discovered,
            "run": len(timings), "skipped": 0, "timings": timings}


def write_record(output: Path, record: dict) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(record, indent=2) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("install", "local", "run", "verify"))
    parser.add_argument("--theme", choices=THEMES)
    parser.add_argument("--bundle", type=Path)
    parser.add_argument("--prefix", type=Path)
    parser.add_argument("--source", type=Path, default=Path.cwd())
    parser.add_argument("--conda", default="conda")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--records", type=Path)
    args = parser.parse_args()
    args.source = args.source.resolve()
    try:
        if args.command == "local":
            tests = discover(args.source)
            if args.theme:
                tests = suites(args.source, tests)[args.theme]
            result = unittest.TextTestRunner(verbosity=2).run(unittest.TestSuite(tests))
            parser.exit(0 if result.wasSuccessful() else 1)
        if args.bundle is None or args.prefix is None:
            parser.error(f"{args.command} requires --bundle and --prefix")
        args.bundle, args.prefix = args.bundle.resolve(), args.prefix.resolve()
        if args.command == "install":
            install(args.conda, args.bundle, args.prefix, args.source)
            return
        if not Path(sys.prefix).samefile(args.prefix):
            raise ValueError("Run the suite with the Python interpreter from the tested prefix")
        identity = check_runtime(args.conda, args.bundle, args.prefix, args.source)
        tests = discover(args.source)
        groups = suites(args.source, tests)
        if args.output is None:
            parser.error(f"{args.command} requires --output")
        if args.command == "verify":
            if args.records is None:
                parser.error("verify requires --records")
            summary = aggregate(args.records, tests, groups, identity)
            write_record(args.output, summary)
            print(f"All {len(tests)} discovered tests covered by {len(groups)} passing suites")
            return
        if args.theme is None:
            parser.error("run requires --theme")
        tests = groups[args.theme]
        identifiers = [test.id() for test in tests]
        result = unittest.TextTestRunner(verbosity=2, resultclass=TimedResult).run(unittest.TestSuite(tests))
        if not isinstance(result, TimedResult):
            raise ValueError("CI runner did not produce timing evidence")
        if check_runtime(args.conda, args.bundle, args.prefix, args.source) != identity:
            raise ValueError("CI runtime changed during the suite")
        passed = result.wasSuccessful() and not result.skipped and all(row["outcome"] == "passed" for row in result.timings)
        record = {"status": "passed" if passed else "failed", "runtime": identity,
                  "theme": args.theme, "tests": identifiers, "run": result.testsRun,
                  "skipped": len(result.skipped), "timings": result.timings}
        write_record(args.output, record)
        if record["status"] != "passed":
            parser.exit(1, "CI suite failed or skipped required coverage\n")
    except (ValueError, OSError, KeyError, TypeError) as error:
        parser.exit(1, f"CI suite rejected: {error}\n")


if __name__ == "__main__":
    main()
