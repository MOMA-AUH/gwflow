# Validation

Use this guide to validate the current checkout. Start with the
[local checks](#local-checks), then use the [container setup](#container-setup)
and [backend acceptance procedure](#live-backend-acceptance) for runtime checks.
The [historical evidence index](#historical-evidence-index) links to results
for specific source revisions and environments.

## Maintainer-led HPC testing

The maintainer routinely tests gwflow on a real Slurm HPC cluster.
This remains maintainer-led validation alongside automated local, container,
and controlled-Slurm checks. The maintainer confirmed this established practice
on November 10, 2026, as recorded in
[#363](https://github.com/MOMA-AUH/gwflow/issues/363).

Use this context when planning validation or reviewing readiness.
The absence of a checked-in or agent-run live-cluster record alone does not
create a release blocker or justify proposing another qualification task.
Specific observed regressions or changed requirements can still warrant
targeted investigation. This guidance adds no HPC run, approval gate, or
release checklist requirement.

Individual CI and release records describe only the environments and checks
actually performed. Routine maintainer testing does not establish a passing
run for a particular commit or broaden the
[supported deployment profile](../operating.md#compatibility-boundary).
The [live backend prerequisites](#live-backend-acceptance), including identical
absolute paths on frontend and compute nodes, still apply.

## Pull request checks

CI compares the complete pull request with its base commit. It uses a lightweight
path only when every changed pathname belongs to this prose allowlist:

- `README.md`
- `CHANGELOG.md`
- `docs/authoring.md`
- `docs/operating.md`
- `docs/reference.md`
- `docs/history.md`
- Markdown files directly inside `docs/releases/` (`docs/releases/*.md`)

The release-note rule does not include nested directories or other file types.

The lightweight path runs the recommended README installation check and the CI
classification and result checks. It also checks the complete diff for whitespace
errors. It does not build packages or execute containers.

Unknown paths select full qualification. Source, tests, package configuration,
workflows, actions, image inputs, compatibility records, ADRs, and agent guidance
therefore select full qualification. A change to both prose and any such path
also selects full qualification. Renames check both the old and new pathname.
Executable files and symbolic links do not qualify as prose.

Both required checks, `tests` and `conda`, run for either path. They require
successful classification and every selected check. A failed, cancelled, or
unexpectedly skipped selected job fails both checks. If CI cannot compare the
complete diff, classification fails instead of accepting a prose-only result.

Explicit release qualification always runs the complete pipeline. It does not
use the pull request classification.

### Installed test suite

Every full qualification runs five Conda jobs in parallel. Each restores the
same build and checks the installed runtime and shared Apptainer fixtures
before and after its tests. The [module assignments](../../tests/ci_suites.toml)
apply both locally and in CI.

| Theme | Responsibility |
| --- | --- |
| `composite` | Composite Tasks and packaged workflows |
| `status` | Status, monitoring and CLI presentation |
| `execution` | Execution, schedulers and containers |
| `storage` | Storage, cleanup and recovery |
| `planning` | Planning, Task lifecycle and package infrastructure |

Each `conda-suite-<theme>` artifact contains `suite.json` with the theme,
test IDs, counts, per-test timings and outcomes, skips and runtime identity. The final
`conda` job independently discovers the full suite in the verified installation.
It requires one passing record per theme, matching runtime and membership,
and every discovered test ID timed exactly once with zero skips. The combined
`suite.json` in `conda-runtime-evidence` lists `tests` in sequential discovery
order and `timings` from the five jobs.

To reproduce a failure, check out the tested revision, follow
[local installation](#local-checks) and [container setup](#container-setup),
and [enable the bioinformatics example](#bioinformatics-example).
For a failure in `conda-suite-status`, run the first command. Substitute
another theme from the table for other failures. Use the second command to
look for dependencies across suites. It runs all tests in one process in
discovery order, independent of the mapping.

```sh
export GWFLOW_TEST_BIOINFORMATICS=1
python tests/ci_suite.py local --theme status
python tests/ci_suite.py local
```

Local runs report unavailable fixtures as skips under normal unittest rules.
CI rejects skips. In Actions, rerun the failed job and its dependents while
the [transfer artifacts](#artifact-retention-and-reruns) remain available.

New tests in an assigned module inherit its theme. When adding, renaming or
moving a module, list its import name (including `test_`, without `.py`)
exactly once in `tests/ci_suites.toml`. Choose by responsibility and keep
each theme nonempty. Named runs validate all assignments against discovery.
Review the per-test timings when rebalancing, move whole modules explicitly,
and run the affected themes and sequential suite to check for order effects.

Manual dispatch of `ci.yml` selects the full pipeline and all release-process
simulations. It does not authorize release publication.

The [November 18, 2026 comparison](ci-shards/README.md) preserves historical
measurements of the former two/four-shard configuration.

### Release-process simulations

Release-process simulations test the machinery that preserves and publishes a
release. They differ from application regression tests and routine compatibility
comparisons against the checkout-pinned baselines from ADR 0018.

| Check | Prose-only PR | Unrelated application PR | Relevant or unknown PR | Explicit release qualification |
| --- | --- | --- | --- | --- |
| README installation and selection regressions | Run | Run | Run | Run |
| Full application suite and real container acceptance | Omit | Run | Run | Run |
| Routine checkout-pinned compatibility | Omit | Run | Run | Run |
| Fresh-cache qualification round trip | Omit | Omit | Run | Run |
| Controlled dependency replacement and fixture profiles | Omit | Omit | Run | Run |
| Qualified release bundle | Omit | Omit | Prepare | Prepare |

The complete PR diff also selects the release-process simulations. Only an
explicit set of presentation, browser, and terminal paths can omit them.
The classifier in `tests/ci_changes.py` records that set. Both paths of a rename
must qualify. Unknown paths and changes to release implementation, packaging,
dependency policy, fixtures, workflows, or qualification inputs run the simulations.
A failed comparison or invalid classification cannot select omission.

An unrelated application PR still runs every application test, real container
acceptance, and the checkout-pinned stable compatibility comparisons. It
produces no qualified release bundle. Explicit release
qualification always runs the simulations for its exact source and package,
regardless of the PR path selection.

### Artifact retention and reruns

Transfer artifacts carry files between jobs in the same workflow run.
`gwflow-container-fixtures`, `gwflow-ci-runtime`, and `gwflow-ci-channel` inherit
the repository default retention. Standalone cache preparation and full
qualification use the same fixture upload step. Fixture caches remain
separate, with the exact input keys and branch access rules described below.
Consumers still require the recorded source and run identities and checksums.

Diagnostic artifacts retain their existing retention policy. These include
`installed-source-evidence`, `conda-suite-<theme>`, `container-acceptance-evidence`,
`conda-runtime-evidence`, and `gwflow-publication-evidence`.
The qualified `gwflow-conda-release` bundle keeps its 90-day retention for
release qualification and publication. Published release attachments remain
subject to the [release preservation policy](../adr/0018-preserve-independent-compatibility-environments.md).
The repository default applies to new transfer uploads. Existing artifacts
keep their original expiry.

After a transfer artifact expires, rerunning only a failed consumer job cannot
download it. Rerun the complete workflow to recreate all transfers and their
matching identities. For a standalone fixture-cache run, dispatch that workflow
again on `master`. Available caches can reduce preparation time, but they do
not replace the required artifacts for that run.

## Local checks

Run from the repository root. Create the development environment with Python
3.12 and the official gwf 3.0.0 package from `gwforg` before installing with pip.
The package metadata requires exactly that gwf version. Install both Task fixture
packages for the packaged-workflow tests:

```sh
conda env create -f environment.yml
conda activate gwflow-dev
python -m pip install .
python -m pip install ./tests/fixtures/packaged_tasks/packages/summary-task ./tests/fixtures/packaged_tasks/packages/report-task
python -m unittest discover -s tests -v
python tests/release_smoke.py
python -m compileall -q src tests example
```

Container tests explicitly skip when their SIF fixtures are unset. Separate
filesystem tests use `/dev/shm` when available and report a skip if no writable
second filesystem is available. Review skips when recording validation scope;
they do not establish runtime or filesystem evidence.

### Installed composite workflows

After the local installation above, run these checks from the repository root.

```sh
python -m unittest discover -s tests -p test_packaged_pair.py -v
python -m unittest discover -s tests -p 'test_composite*.py' -v
python -m unittest discover -s tests -p test_exposed_outputs.py -v
```

The [packaged Pair example](../operating.md#run-the-packaged-pair-example)
runs on local workers. Its tests compare dry runs with submissions, JSON
attempt IDs, log history and computation traces. They check Join's single
installed report by inventory, link count and local device and inode. Batch
IDs distinguish the two files from a fresh Left attempt. The nested workflow
checks shared and independent inputs across two Pair instances.

The other tests exercise qualified selection, waits, reader protection,
Completion and recovery with local workers, controlled Slurm commands and
interruptions during cleanup, compaction and installation. Live Slurm
testing remains [maintainer-led](#maintainer-led-hpc-testing). The separate
[pinned upgrade comparisons](compatibility/README.md#journey-and-evidence)
cover ordinary workflows with all affected jobs confirmed inactive at handoff.

## Container setup

Use Linux and deployment-provided Apptainer 1.5.4 on `PATH`. Prepare all three
fixtures before running the full suite with containers or the acceptance runner:

```sh
mkdir -p build/validation
apptainer build build/validation/basic.sif tests/fixtures/container.def
apptainer build build/validation/summary.sif tests/fixtures/packaged_tasks/images/summary.def
apptainer build build/validation/report.sif tests/fixtures/packaged_tasks/images/report.def
export GWFLOW_TEST_SIF="$PWD/build/validation/basic.sif"
export GWFLOW_TEST_SUMMARY_SIF="$PWD/build/validation/summary.sif"
export GWFLOW_TEST_REPORT_SIF="$PWD/build/validation/report.sif"
```

Fixture builds require access to the base image registry. Set but unusable
fixtures fail validation. Rerun the local checks above after fixture setup to
include real container execution. The
[packaged Task fixtures](../../tests/fixtures/packaged_tasks/README.md) retain
coverage for installed Task packages and the producer-cleanup-consumer scenario.

CI prepares one complete fixture set for each pipeline. The preparation job
can reuse a cache, a saved copy of unchanged images from an earlier run.
It accepts only an exact match for the runner platform, Apptainer version,
image definitions, copied sources, and build configuration. The definitions
pin the base image by its immutable digest. Changes to these inputs select
a new cache entry.

The preparation job compares every cached image with its recorded checksum.
It rebuilds incomplete or corrupt cache entries. It then uploads one artifact
with the current source and run identities.
Each test group and container acceptance job installs Apptainer, downloads
that artifact, and compares its identities and checksums before use.
Missing images or corrupt bytes in that artifact fail validation.
Failed preparation also fails validation.

The fixture artifact remains separate from the tested gwflow Conda package
and its runtime record. Container and bioinformatics tests remain enabled in
every full-suite group. CI retains preparation and consumer setup timings
with the fixture evidence to compare elapsed time and total runner time.

GitHub limits cache access by branch. A pull request can read its base branch
cache. A cache saved by a pull request belongs to that request's merge ref.
Other pull requests and the base branch cannot read it. See the
[GitHub cache access rules](https://docs.github.com/en/actions/reference/workflows-and-actions/dependency-caching#restrictions-for-accessing-a-cache).
Do not assume that a successful pull request populates the shared base cache.

To populate the cache for other pull requests, run the fixture workflow on
`master` after the fixture changes merge:

```sh
gh workflow run fixture-cache.yml --ref master --repo MOMA-AUH/gwflow
```

This workflow prepares fixtures without release publication or the full suite.
The full qualification pipeline still runs every installed-package test and
real container acceptance when it reuses cached images. The fixture manifest
records whether preparation built or reused the images, with setup timings.

To refresh the base image, resolve the replacement digest from its registry.
Update all three definitions and run full qualification before merging.
The pinned build tools are in `tests/fixtures/image-build-requirements.txt`.
Changes to that file, the definitions, or copied sources change the cache key.
Changes to the fixture helper or Apptainer installation policy also invalidate it.
To discard an otherwise unchanged entry, delete its key from the repository's
Actions cache and rerun the fixture workflow. Cache misses rebuild all three
images. Unavailable cache storage does not remove the full build path.

## Bioinformatics example

The [public example](../../example/README.md) uses committed synthetic reads and
a public Python image and four public Bioconda images.
Its ordinary test checks that the committed dataset regenerates exactly.
Real execution uses Apptainer and must be enabled explicitly.

From the repository root, enable real container execution:

```sh
GWFLOW_TEST_BIOINFORMATICS=1 python -m unittest discover -s tests -p test_example.py -v
```

The tests start local workers in a temporary directory and acquire missing images.
They compare the actual alignment statistics with the committed expectations and
inspect both samples in the combined report. They also clean the producer Tasks,
run the report from retained statistics, and establish that unchanged reruns
submit no new jobs. The archive case replaces one sample's FASTQs with a verified
SPRING archive, checks Reuse for all three Tasks, and forces a fresh alignment from the archive.

Use `GWFLOW_IMAGE_CACHE` to select a different image cache if needed.
Keep `GWFLOW_TEST_BIOINFORMATICS=1` set when running the full suite to include this
integration test. An unset variable skips real bioinformatics execution and does
not establish container evidence.

## Live backend acceptance

The [acceptance runner](../../tests/validate_containers.py) exercises installed
public CLI behavior with real local workers or Slurm. Install the project and
Task fixture packages and prepare all three fixture images first.
Focused registry validation also requires these fixtures.
Choose a new evidence root for every invocation:

```sh
python tests/validate_containers.py --backend local --root build/validation/local-acceptance
python tests/validate_containers.py --backend slurm --queue short --root build/validation/slurm-acceptance
```

For Slurm, select an available site partition with `--queue`; `short` is the
example above. The runner uses the deployment's `sbatch` and `sacct`, requesting
one core, 256 MB, and two minutes per job. The installed environment, workflow,
evidence root, managed storage, and SIF files must be visible at the same absolute
paths on frontend and compute nodes. Registry acceptance also requires matching
CPU architectures and frontend registry access.

The default command/wait timeout is 600 seconds; change it with `--timeout` for
the deployment. A failure retains evidence and does not automatically cancel
submitted jobs. Inspect outstanding jobs before rerunning. Missing prerequisites
and skipped cases fail the acceptance runner.

Use `--case` for focused acceptance; omitting it runs every case. For registry
images, run the deterministic tests and the real backend cases:

```sh
python -m unittest discover -s tests -p 'test_registry*.py' -v
python tests/validate_containers.py --backend local --case registry --root build/validation/registry-local
python tests/validate_containers.py --backend slurm --queue short --case registry --root build/validation/registry-slurm
```

The registry case creates an isolated image cache under its evidence root and
acquires its image on the frontend. It checks cold acquisition, warm execution,
cache preservation, and recovery after an expected worker Input-baseline refusal.
Other container cases use the prepared fixtures.

The [bioinformatics example tests](#bioinformatics-example) cover logical inputs.
They clean the intermediates, reuse the completed Task after switching to a
SPRING archive, and force fresh computation from that archive.

## Planning performance checks

These tests use controlled workloads and observe the public CLI. They require
the installed project and local workers; their image observations use fixture
executables and do not require a live registry or Slurm:

```sh
python -m unittest discover -s tests -p 'test_planning*.py' -v
```

The [combined acceptance record](planning-performance/acceptance.json) preserves
the historical baseline comparison commands, workload, counts, and timing limits.
Running the current tests checks the installed implementation; it does not
reproduce old measurements automatically. Instrumented operation counts and
uninstrumented command times measure different things.

The [Task registration measurements](task-registration/measurements.json)
cover authoring 200, 400, and 800 independent Tasks before planning starts.
Run `python tests/benchmark_task_registration.py` to measure an installed version.

The [result ownership measurements](result-ownership-submission-621.json)
compare fresh submissions of 4, 8 and 16 independent Tasks using local workers.
The frontend visited 4, 8 and 16 recorded Tasks across all inventory scans,
down from 16, 64 and 256. Run `python tests/benchmark_ownership_submission.py`
against an installed version to collect filesystem counts and separate
uninstrumented submission times. Worker Completion runs outside the measurement.

The [current Task attempt measurements](attempt-reads-622.json) cover one
producer and two consumers that each read three Retained outputs. During
`gwflow run`, 31 recorded lookups opened 31 locks and created 31 access
markers, down from 62 each. Forcing one consumer reduced both counts from
38 to 19 while the same 35 JSON decodes remained necessary. Run
`python tests/benchmark_attempt_reads.py` against an installed version to
measure frontend operations and separate uninstrumented command times.

The [fresh Slurm admission measurements](slurm-admission-623.json) vary one
or three producers and three or six consumer jobs independently. With three
producers and six consumer jobs, producer record reads fell from 252 to 48.
Lock opens and access marker creations each fell from 54 to 18. Both versions
issued only the initial frontend queue query. Run
`python tests/benchmark_slurm_admission.py` against an installed version for
filesystem counts and separate submission timings with controlled Slurm
commands and a local worker.

The [submission directory measurements](submission-directories-624.json)
compare fresh submissions and retries of one or four Tasks at two path
depths. With four Tasks and 20 extra path components, frontend directory
opens fell from 29,255 to 2,601 on the fresh run and from 15,120 to 1,792 on
retry. The counts include direct Linux `openat2` calls, each of which still
resolves a path in the kernel. Run `python tests/benchmark_submission_directories.py`
against an installed version for operation counts, descriptor peaks and separate
uninstrumented command times with local workers. The tests also exercise
the component walk used when the kernel or a syscall filter denies `openat2`.

The [cleanup and log measurements](command-directories-635.json) cover 16
completed Tasks with local workers. With 20 extra path components, frontend
directory opens fell from 3,243 to 602 for a selected cleanup preview, from
6,882 to 986 for deletion and from 6,695 to 970 for a Task history index.
The comparison also covers a full preview and an individual stream. These
reductions require Linux `openat2`. The component walk can take more opens.
Run `python tests/benchmark_command_directories.py` against each installed
version from the same test checkout for counts and separate uninstrumented
times. The shared-host timings varied in both directions.

The [cleanup ownership measurements](cleanup-ownership-636.json) count
record lock opens and access marker creations. With 16 completed Tasks,
each count fell from 240 to 192 for a full preview and from 104 to 94 for
deleting one Task's work. For a single Task with three transfer operations
after two Repairs, the counts fell from 17 to 14 for preview and from 97
to 83 for deletion. Run `python tests/benchmark_cleanup_ownership.py`
against each installed version from the same test checkout. Each case
includes three separate uninstrumented timings on fresh workflows.

The [cleanup inventory measurements](cleanup-inventory-637.json) compare
selected and full previews with one or 16 completed Tasks. With 16 Tasks
and no previous attempts, `clean task0` read 16 selections and 17 attempt
state documents, down from 33 and 49. A full preview read 16 and 32,
down from 48 and 64. Lock opens fell from 57 to 24 and from 192 to 144,
respectively. Both previews still read each selection once with two
previous attempts per Task. Run `python tests/benchmark_cleanup_inventory.py`
against each installed version from the same test checkout. The counts
include eligibility checks. Separate uninstrumented timings on the shared
host varied in both directions.

The [Slurm cleanup measurements](cleanup-slurm-638.json) record each
`sacct --jobs` argument. With four independent Tasks, `clean task0` requested
three IDs instead of 12. Full preview still requested 12 in one batch.
Full deletion requested 48 IDs instead of 156 across the same 13 live queue
and accounting checks. With three unrelated Tasks, deleting one Internal
Retained output and its owner's work requested 48 IDs instead of 132.
A repeat preview queried just the owner's three jobs. Run
`python tests/benchmark_cleanup_slurm.py` from the same test checkout
against each installed version. Controlled Slurm commands run jobs on local
workers. Three separate uninstrumented timings per case included command
startup on a shared host. Median deletion times increased in these runs.
The measurements establish a reduction in requested IDs.

The [Internal Retained output measurements](cleanup-outputs-639.json)
vary eligible files and unrelated Tasks independently. Each Task has
one superseded attempt. With five unrelated Tasks, deleting three files
and five workspaces in Pair reduced frontend inventory visits from 70
to 10 and superseded attempt state reads from 75 to 15. All six fresh
declaration processes still ran. Their combined Task selection reads
fell from 60 to zero. The frontend checks each file's current Completion,
installation and reader evidence after intent and again after detachment.
Run `python tests/benchmark_cleanup_outputs.py` from the same test checkout
against each installed version. All four median command times increased
across three separate uninstrumented runs per case. The three-file case
with five unrelated Tasks took 2.658 seconds, up from 2.588 seconds.

The [log inventory measurements](log-inventory-640.json) cover one and 16
completed Tasks, up to two previous attempts and up to two retries per Task.
With 16 Tasks and one attempt each, `logs task0` and an individual stream
visited 16 Tasks each, down from 32. Record lock opens fell from 68 to 36
for the index and from 65 to 33 for the stream. For `logs task0 --history`,
visits fell from 48 to 16 and lock opens from 104 to 39.
Its median elapsed time fell from 0.269 to 0.233 seconds on this host.
Run `python tests/benchmark_log_inventory.py` from the same test checkout
against each installed version. The probe counts frontend record reads,
directory listings and record lock opens. Each command also runs three
times without instrumentation.

The [Cancellation and recovery measurements](selected-attempts-641.json)
select `task0` among one, four or 16 independent Tasks. With filtering,
each command listed Task names once and read one selection. With 16 Tasks,
record lock opens fell from 24 to nine for `cancel task0 --dry-run`,
three controlled Cancellation requests and `recover task0` on completed
work. Resolving one Submission took 11 lock opens, down from 26. Its median
time fell from 0.230 to 0.220 seconds. Three of the four single-Task
medians increased. Required checks can still read bound producers when
a consumer lacks a preparation outcome. Run
`python tests/benchmark_selected_attempts.py` from the same test checkout
against each installed version for operation counts and three separate
uninstrumented timings per command.

## Historical evidence index

The [installed compatibility guide](compatibility/README.md) describes how
CI restores independent runtimes for forward 1.x upgrade checks. The
[baseline descriptor](compatibility/baseline.json) pins the original v1.0.0
baseline and the latest stable baseline selected by this checkout. It retains
the native gwf 3 bootstrap pin for historical context.

- [Integrated v1 lifecycle qualification](managed-lifecycle/v1-candidate.md)
  records the tested candidate, decisions across commands, and test inventory.
  The [first stable handoff](managed-lifecycle/v1-release-handoff.md) documents
  the preparation rehearsal and baseline transition.
- The [automatic compaction acceptance record](automatic-compaction/README.md)
  covers installed workers, recovery, concurrent writes, and the retained
  metadata bound. The [scale and live Slurm record](compaction-scale/README.md)
  covers metadata counts, planning I/O, and the shared-filesystem journey.
- The [v0.8.0 candidate record](v0.8.0/acceptance.md) covers regression journeys
  and interactive measurements. The [publication record](v0.8.0/publication.md)
  identifies the published artifact and its installation and smoke checks.
  The interactive status work also has [refresh and filter acceptance](status-browser/acceptance.json)
  and [captured browser measurements](status-browser/measurements.json).

The release column identifies the release associated with the feature. Tested
package metadata can precede that release; for example, the registry runs used
gwflow 0.4.1 and the planning measurements used 0.5.0. Follow each record for its
exact environments and limitations. Dates for planning evidence are its recording
dates from Git history; those records do not state separate measurement dates.

| Scope and records | Tested source identifier | Date | Associated release |
| --- | --- | --- | --- |
| Managed lifecycle: [acceptance](managed-lifecycle/acceptance.md) | gwflow 0.3.0 package; exact tested commit unrecorded | 2026-10-01 | v0.3.0 |
| Containers: [acceptance](containers/acceptance.md), [runtime observations](containers/runtime.json) | Runtime source `ec06a4f`; subsequent acceptance and correction revisions are recorded separately | 2026-10-01 | v0.4.0 |
| BeeGFS identity correction: [observations](containers/beegfs-identity.json), [explanation](containers/acceptance.md#beegfs-directory-identity-correction) | Source SHA256 in record, with base `f02bf86` | 2026-10-01 | v0.4.0 |
| Registry images: [acceptance](registry-images/acceptance.md), [runtime observations](registry-images/runtime.json) | Production base `587a49d`; acceptance implementation `86800de` | 2026-10-04 | v0.4.2 |
| Planning performance: [combined acceptance](planning-performance/acceptance.json) | Optimized production source `4d6cec1`; baseline and intermediate revisions in record | 2026-10-07 | v0.5.1 |

The intermediate planning records retain the individual changes' measurements
and regressions referenced by the combined acceptance record:

| Scope and record | Issue | Recording date |
| --- | --- | --- |
| [Task-job observations](planning-performance/task-job-observations.json) | [#146](https://github.com/MOMA-AUH/gwflow/issues/146) | 2026-10-06 |
| [Producer evidence](planning-performance/producer-evidence.json) | [#147](https://github.com/MOMA-AUH/gwflow/issues/147) | 2026-10-07 |
| [Shared inputs and images](planning-performance/shared-inputs-and-images.json) | [#148](https://github.com/MOMA-AUH/gwflow/issues/148) | 2026-10-07 |
| [Directory reads](planning-performance/directory-reads.json) | [#149](https://github.com/MOMA-AUH/gwflow/issues/149) | 2026-10-07 |

## Recording evidence

The interactive log resource tests also require a Linux `/proc` filesystem and
a C compiler named `cc`. Their test-only libc probe counts bytes returned by real
file reads and can hold a selected read to verify terminal responsiveness and
reader cleanup. It is loaded only in the test subprocesses and does not replace
gwflow modules or file contents. Captured-data paging checks measure retained
text and reconstruct a line larger than the window across UTF-8 boundaries;
installed-terminal checks cover streams, history, refresh, and cancellation of
blocked reads. These checks use no production cluster access.

The [collapsed tree measurements](status-browser/tree-measurements.json) for
[#594](https://github.com/MOMA-AUH/gwflow/issues/594) cover 2,051 Tasks and
6,150 jobs on an Apple M4 running Linux in Docker. The keyboard sequence opened
Market, the Baskets group and its west instance. The list grew from one row to
five while 2,048 Sort instances stayed collapsed. At 40 × 12, 80 × 24 and
120 × 40 each session used one captured snapshot for 12 cycles. Median times
for single-key actions ranged from 96 to 113 ms including Textual key delivery
and animation settling. These observations exclude inspection and terminal
emulator latency. CI checks the visible results without timing thresholds.
Reproduce the measurements in the installed Linux environment with

```sh
python tests/benchmark_status_browser.py --tree --cycles 12 --output build/validation/status-browser/tree-measurements.json
```

The [live-follow measurements](status-browser/follow-measurements.json) record
issue #232's actual log-read bytes and resource checks through rapid appends,
replacement, incomplete UTF-8, and repeated follow/pause/close cycles. The record
identifies the reviewed source commit and records the then-installed gwflow
version, 0.7.0. To measure a current checkout, install it and run:

```sh
python tests/benchmark_status_follow.py --output build/validation/status-follow/measurements.json
```

The follow and installed-terminal regression files separately cover missing and
unreadable logs, pending retries, scrolling, refresh, exact-submission pinning,
and blocked-reader cleanup. Both run in the ordinary full test suite. These
implementation checks do not substitute for release-artifact validation.

Keep raw logs, generated workflows, and machine-specific transcripts under the
ignored `build/validation/` directory. The acceptance runner writes environment
and summary JSON plus per-case command transcripts there. Commit selected
evidence under the relevant feature directory, preserving historical observations
when adding later results. Identify each record's scope, date, tested source,
versions, and associated release or issues.

Follow the [validation evidence convention](../../AGENTS.md#validation-evidence):
normalize paths with documented placeholders, preserve commands, results and
relevant device/inode observations, and verify JSON syntax and path normalization
against the raw evidence. Tests and [CI](../../.github/workflows/ci.yml) provide
ongoing checks; historical records preserve the outcomes of particular runs.
See [releasing](../releasing.md) for artifact and publication checks.
