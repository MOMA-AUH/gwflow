# First stable release handoff

This record preserves the preparation rehearsal for v1.0.0. The release was
subsequently published and pinned as the original stable baseline.
[Published release notes](../../releases/v1.0.0.md) · [Baseline descriptor](../compatibility/baseline.json)

The accepted master commit is `20a0a4ba48716c90dd92393a06a9b22c21b56a43`. On 2026-12-05, GitHub's latest published final was `v0.12.9`, released from `9c0d4465abbe0d2034f0b7b79646ebdc04b55ff9`. The repository version check accepted `v1.0.0` as the next major and rejected `v1.0`. The accepted source contains the same runtime tree as the integrated lifecycle qualification. [Accepted source](https://github.com/MOMA-AUH/gwflow/commit/20a0a4ba48716c90dd92393a06a9b22c21b56a43) · [Previous release](https://github.com/MOMA-AUH/gwflow/releases/tag/v0.12.9) · [Merged changes](https://github.com/MOMA-AUH/gwflow/compare/v0.12.9...20a0a4ba48716c90dd92393a06a9b22c21b56a43)

When the rehearsal concluded, release preparation was ready to request and both
the request and notes approval were pending. The planned preparation began by
checking the proposed tag against the latest published final and reconciling any
newly merged changes before proposing the notes.
[Release procedure](../../releasing.md#ask-the-release-assistant)

## Inputs for release notes

- **Stable contract.** Starting at v1.0.0, forward 1.x upgrades preserve the public authoring API and CLI. An unchanged workflow can reuse valid retained results after work cleanup. Valid inactive partial attempts retain successful computation across retry, Repair and interrupted result installation. The workflow and storage paths stay fixed. Pre-1.0 formats retain their individual documented contracts. [Compatibility boundary](../../operating.md#compatibility-boundary) · [ADR 0010](../../adr/0010-preserve-public-interfaces-and-completed-work-through-1-x.md)
- **Which work can change.** Cleanup and fresh replacement recheck the affected attempts and earlier retry Submissions at each removal. Consumer admission rechecks bound producers. Retry protects running computations before replacing their execution identities. Repair, resumed transfers and recreation of missing managed roots recheck activity before changing storage, including consumers outside the selected scope. Continued independent work and checked Reuse after legitimate accounting expiry are covered. [Integrated cases and verdict](v1-candidate.md)
- **Recovery and reporting.** Recovery can resolve an interrupted replacement after independently confirmed inactivity. Wait follows the admitting scheduler across retry history. Cancellation reports a recorded outcome separately from whether the underlying job is verifiably inactive now. These are operator-relevant changes since v0.12.9. [Interrupted replacement](https://github.com/MOMA-AUH/gwflow/pull/539) · [Wait](https://github.com/MOMA-AUH/gwflow/pull/540) · [Cancellation receipts](https://github.com/MOMA-AUH/gwflow/pull/541)
- **Deployment.** Use Linux and Bash, Python 3.12 and exactly gwf 3.0.0, with managed local workers or Slurm. Containers require deployment-provided Apptainer 1.5.4. Use one physical frontend for a workflow. Its jobs must see the same coherent storage and image paths. Recreating a missing managed root requires atomic no-replace directory rename on that root’s filesystem. Keep the recommended Conda installation channels in the README. The accepted PR passed 1,318 installed tests, controlled scheduler and container qualification, and independent runtime comparison. The lifecycle inventory exercised 83 cases with controlled Slurm commands and real local workers. [Hosted qualification](https://github.com/MOMA-AUH/gwflow/actions/runs/47507310726) · [Deployment profile](../../operating.md#compatibility-boundary) · [Storage contract](../../reference.md#storage) · [Maintainer-led HPC scope](../README.md#maintainer-led-hpc-testing)
- **Upgrade procedure.** Freeze new submissions, finish or cancel all affected queued and running computation and lifecycle jobs, and independently confirm whole-workflow inactivity on the admitting schedulers. Investigate unresolved identities before an operator recovery assertion. Stop local workers, keep workflow, bookkeeping, work, results, staging and image paths in place, and update the frontend and workers together. Check `gwflow --version`, restart workers, inspect `gwflow status '*' --details` and `gwflow run --dry-run --details`, then resume with ordinary run. Live upgrades, mixed versions, downgrades and storage relocation are outside the guarantee. [Operator upgrade guide](../../operating.md#upgrade-with-all-jobs-inactive)

## Disposable preparation rehearsal

An archive of the accepted commit supplied all source and tests. The following
edits were rehearsed for the preparation PR. Paths throughout this record are
relative to the repository root.

| File | Rehearsed edit |
| --- | --- |
| `pyproject.toml` | Change the gwflow project version from `0.12.9` to `1.0.0`. |
| `conda-recipe/meta.yaml` | Change the Jinja `version` from `0.12.9` to `1.0.0`. |
| `README.md` | Change both `v0.12.9` occurrences in “Run the example” to `v1.0.0`, including `git clone --branch v1.0.0`. |
| `tests/fixtures/packaged_tasks/packages/summary-task/pyproject.toml` | Change the dependency from `gwflow>=0.12.0,<0.13` to `gwflow>=1.0.0,<2`. Keep `gwflow-summary-task` at `0.5.0`. |
| `tests/fixtures/packaged_tasks/packages/report-task/pyproject.toml` | Apply the same dependency change. Keep `gwflow-report-task` at `0.5.0`. |

The fixture range follows the stable major exercised by the matching checkout. The previous tag retains the fixture sources for its pre-1.0 family. In an isolated Linux x86_64 environment, pip rejected the staged v1.0.0 project with the original fixture bounds. With the two edits, normal dependency resolution installed all three distributions together. Python reported 3.12.16, gwf reported 3.0.0 and gwflow reported 1.0.0. Both installed fixture distributions reported 0.5.0 and admitted 1.0.0 while excluding 2.0.0. `pip check` reported no broken requirements.

From a fresh copy of the accepted commit, apply the table and use the repository's supported development dependencies. Run the following checks in that environment.

```sh
python tests/check_release_version.py v0.12.9 v1.0.0
python -m pip install . ./tests/fixtures/packaged_tasks/packages/summary-task ./tests/fixtures/packaged_tasks/packages/report-task
gwf --version
gwflow --version
python -m pip check
python tests/release_smoke.py
```

All three installed release-smoke scenarios passed. They exercised separately packaged Tasks with producer cleanup and a new consumer, logs/retry/cancellation troubleshooting, and operator recovery preserving successful siblings. The smoke ran against the package installed from the rehearsed source on Linux. [Release smoke](../../../tests/release_smoke.py) · [Supported setup](../README.md#local-checks)

The version-aligned recipe also built and passed its import and CLI tests with Conda Build 26.7.1 on macOS arm64, using a local channel of cached packages with uploads disabled. A fresh Conda prefix installed `gwflow-1.0.0-py_0.conda` from the rehearsal channel. Its package record matched the locally built file's SHA-256, `0ec7c45cd776aa903a36de5bbc86e9b62cc3b29adfb3b0a00743f137c4c078f5`. Installing both example distributions in that prefix preserved their 0.5.0 versions. The CLI reported 1.0.0 and `pip check` passed. This digest identifies only the disposable build. Exact-tag qualification supplies the publishable package and digest.

For the Conda rehearsal, `CACHED_CHANNEL` is the absolute directory of the indexed dependency cache, `ARTIFACTS` is the local build output channel, and `FRESH_PREFIX` is an unused environment path. With the temporary offline Conda configuration and libmamba solver, run from the version-aligned source tree.

```sh
conda-build --no-anaconda-upload --override-channels -c "file://$CACHED_CHANNEL" --output-folder "$ARTIFACTS" conda-recipe
conda create --offline --override-channels -y -p "$FRESH_PREFIX" -c "file://$ARTIFACTS" -c "file://$CACHED_CHANNEL" python=3.12 gwflow=1.0.0 pip setuptools
"$FRESH_PREFIX/bin/python" -m pip install --no-build-isolation ./tests/fixtures/packaged_tasks/packages/summary-task ./tests/fixtures/packaged_tasks/packages/report-task
"$FRESH_PREFIX/bin/gwflow" --version
"$FRESH_PREFIX/bin/python" -m pip check
```

## Planned delivery after notes agreement

1. Recheck the comparison against the agreed source. Apply the rehearsed edits, stage the agreed notes at `docs/releases/v1.0.0.md`, and deliver the preparation PR through required CI and a protected squash merge. Record the resulting master SHA. Use that merge SHA as the release source for every subsequent step. [Preparation and approval](../../releasing.md#ask-the-release-assistant)
2. Recheck the latest published final and canonical tag. Create the annotated `v1.0.0` tag at the approved merge and push that tag. Verify the full release qualification succeeded on the exact tag and peeled commit, including release simulations. Record its successful run ID and the immutable `gwflow-conda-release` artifact ID selected by the release verifier. [Tag qualification](../../../.github/workflows/release-qualification.yml) · [Bundle selection](../../../tests/select_ci_release.py)
3. Publish those qualified package bytes to the MOMA-AUH Conda channel. Require a fresh channel install and release smoke with the expected version, source, package hash and publication provenance. Download the following three draft assets into a new directory — `gwflow-1.0.0-py_0.conda` (use the actual qualified build filename), `gwflow-1.0.0-validation.tar.gz`, and `SHA256SUMS`. Run `python tests/release_artifacts.py unpack --bundle DOWNLOADED_ASSETS --output NEW_DIRECTORY --tag v1.0.0 --source RELEASE_SHA`, substituting the downloaded directory, a new destination and the full release commit. Compare both checksum lists, package identity, qualification and publication evidence against the selected bundle. Verify the tag, then publish the checked GitHub draft as a final release with the agreed notes and verified results. [Publication workflow](../../../.github/workflows/release.yml) · [Asset verification](../../releasing.md#stable-release-attachments)

## Planned follow-up after publication

In a protected follow-up PR, synchronize the final GitHub description into `docs/releases/v1.0.0.md` and verify exact text equality. Read the actual published tag, peeled release commit, channel verification and all three downloaded asset digests. Cross-check each digest against the published assets. In the schema-2 baseline descriptor, replace `stable: null` with `stable.original` and `stable.latest` set to the same verified release reference and `stable.intermediate` set to `[]`. Each reference records the version, full source SHA, and each actual asset filename with its published URL and SHA-256. The current bootstrap pin is provisional. The first stable references must come from the published release. [Baseline descriptor](../compatibility/baseline.json) · [Pinned selection](../compatibility/README.md#select-pinned-releases-in-ci)

Compare the preserved schema-1 reader and its fixed assertions with the published v1.0.0 report contract. Its current SHA-256 is `260d79e9679ae6b4f59951c6d8f69d09a84b404ebe098afb45f0d8026c1a6c6f`. Record the release in the reader descriptor after verification. If the published contract requires a correction, preserve this reader and give the corrected reader a separate identity. Confirm the follow-up PR selects the published asset-backed runtime once for both original and latest roles, restores it independently, and exercises the completed and incomplete upgrade journeys and reader reports with passing CI. Merge that PR before preparing another candidate. For later stable releases, retain the original pin and update latest from each successful publication. [Reader and descriptor](../compatibility/README.md#preserved-json-status-consumer) · [Independent comparisons](../compatibility/README.md#compare-independent-runtimes)
