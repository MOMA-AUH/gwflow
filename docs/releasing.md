# Conda release

## Ask the release assistant

Say **Make release vX.Y.Z** or **Make vX.Y.Z release**, using a concrete version.
The repository's [gwflow-release skill](../.agents/skills/gwflow-release/SKILL.md)
proposes release notes from merged changes and waits for your explicit agreement.
You can revise the notes before agreeing. Version changes, PRs, and tags begin
after that agreement.

Before proposing notes, check the requested tag against GitHub's latest
published non-prerelease. From `v1.2.3`, the next patch is `v1.2.4`, the next
minor is `v1.3.0`, and the next major is `v2.0.0`. For an explicitly requested
prerelease, apply the same rule to its base version. Set `REQUESTED_TAG` to the
requested tag and run the check from the repository root.

```sh
latest=$(gh api repos/MOMA-AUH/gwflow/releases/latest --jq .tag_name) &&
  python tests/check_release_version.py "$latest" "$REQUESTED_TAG"
```

Your notes approval authorizes the remaining delivery: prepare and merge the
version PR through required CI, push the tag, wait for qualification of that exact
release commit, monitor Conda publication, verify the draft assets, and publish the
GitHub release. The assistant then merges synchronized final notes and any
applicable stable baseline pins through the protected PR process. No separate
publish confirmation is needed. Material changes to the agreed release scope
or notes require renewed agreement.

Releases are normal GitHub releases by default, including pre-1.0 releases.
Request a prerelease explicitly when desired. Proposed notes, approval, source
revisions, and delivery progress are saved under ignored
`build/validation/releases/` so interrupted work can resume. Questions about
releasing and edits to this process do not start a release.

The Actions workflow still prepares a draft after Conda publication. The
assistant completes GitHub publication after notes approval and asset checks;
when following the guide manually, review and publish the draft yourself.

The [first stable release handoff](validation/managed-lifecycle/v1-release-handoff.md)
records the accepted source, rehearsed preparation edits, note inputs and
postpublication baseline procedure for v1.0.0.

## Release requirements and delivery

Pre-1.0 releases follow the [pre-1.0 development decision](adr/0001-pre-1-0-development.md).
Beginning with v1.0.0, releases preserve the public authoring API, CLI and valid
inactive work across forward 1.x upgrades at unchanged paths.
[Stable compatibility decision](adr/0010-preserve-public-interfaces-and-completed-work-through-1-x.md)

The supported release environment is Python 3.12 and exactly gwf 3.0.0.
`pyproject.toml`, `environment.yml`, and `conda-recipe/meta.yaml` carry those same bounds.
Install the official gwf 3.0.0 Conda package from `gwforg` before pip installation.
Keep that upstream artifact unmodified.
The v0.4.0 container profile is Linux local workers and Slurm with
deployment-provided Apptainer 1.5.4. The
[validation record](validation/containers/acceptance.md) documents real execution
on both backends, the BeeGFS storage correction, and
deployment limits. Broader runtime and backend support has not been verified.
The [runtime capture and restoration procedure](validation/conda-runtime.md)
checks exact dependency reconstruction before stable release preservation.
Full qualification runs this procedure when CI selects release-process
simulations. Release tags always select it.
Keep the README's recommended installation on the published `gwflow` Conda
package from `MOMA-AUH`, with `gwforg` and `conda-forge` for dependencies.
Keep checkout environments and pip installation in the developer validation guide.
Dependency upgrades must preserve this installation policy. Update the example
checkout tag to match the published release when preparing release documentation.
CI checks this policy with `python3 -m unittest discover -s tests -p test_readme.py -v`.
Use the [validation guide](validation/README.md) for current setup and checks,
and its evidence index to find the relevant historical records.
Operators should use the [operating and upgrade guide](operating.md) for force,
cleanup, unresolved submissions, and upgrades with all affected jobs inactive.

On pull requests, `ci.yml` uses the complete diff to select documentation checks
or the full `qualification.yml` workflow. The required aggregate checks are
`tests` and `conda`. Both require successful classification and every selected
job to pass. A failed, cancelled, or unexpectedly skipped job fails both checks.
Ordinary pushes to `master` do not repeat PR qualification. See the
[PR selection rules](validation/README.md#pull-request-checks).

Full qualification builds the candidate Conda package once. Five parallel
[Conda suites](validation/README.md#installed-test-suite) run all installed
tests, including real Apptainer tests. A separate job, `containers`, runs
container acceptance against the same package and runtime. The reusable
workflow's `conda` job requires the build, fixtures, all five suites and
container acceptance to pass. It independently discovers the tests and
checks that every test ran exactly once in its assigned suite in the
expected runtime with zero skips.
The [two- and four-shard comparison](validation/ci-shards/README.md) records
historical timing measurements. For failed jobs, see the
[artifact retention and rerun instructions](validation/README.md#artifact-retention-and-reruns).

The reusable workflow's `tests` job checks pip installation, CLI startup,
interactive status, and release smoke scenarios. While the checkout has no
stable pins, this job compares the candidate with a pinned pre-1.0 source
installation using shared dependencies. With stable pins, the `conda` job
compares the candidate with the preserved releases in independent environments.
The [execution matrix](validation/README.md#release-process-simulations)
identifies which PRs also run release-process simulations and prepare a
qualified release bundle.

Manual dispatch of `ci.yml` runs full qualification and all simulations.
Publication requires successful tag-triggered qualification of the exact release
commit and package. New commits cancel superseded PR runs. A separate
concurrency group protects release qualification from those cancellations.

Live Slurm evidence remains separate. Branch protection applies to administrators
with no bypass actors, requires a pull request and linear history, and the
repository permits squash merges only. Reviewer approval is optional; the branch
must be up to date with `master` before merging.

For a release, make sure that `pyproject.toml` and `conda-recipe/meta.yaml`
match the intended version. Merge the preparation PR through required CI.
Push a matching `v<version>` tag at the approved commit on `master`.
The `release-qualification.yml` workflow runs complete qualification for that
exact tagged commit through the same reusable pipeline as PRs.
Its preflight checks master membership and package versions. For tag pushes, it
also checks the version against the latest published release before qualification.
A PR's synthetic merge commit cannot qualify the final release commit.

To qualify a commit without publishing, dispatch `release-qualification.yml`:

```sh
gh workflow run release-qualification.yml --repo MOMA-AUH/gwflow \
  --ref master -f source=FULL_SOURCE_COMMIT -f tag=vVERSION
```

Replace the placeholders with the full commit SHA and matching package version.
The chosen ref must resolve to that exact commit.
Use an existing matching release tag as `--ref` for an older release commit.
If `master` moves before dispatch, the source mismatch fails qualification.
Manual qualification never starts publication.

After tag qualification succeeds, `release.yml` selects that trusted successful
run and downloads `gwflow-conda-release` by its immutable artifact ID.
Selection requires the same repository, exact commit, recognized qualification
workflow, and successful completion. PR runs and fork runs cannot qualify publication.
Failed, cancelled, missing, expired, or mismatched qualification stops publication.
The bundle remains available for 90 days, subject to repository retention limits.
Rerun failed qualification jobs, then retry publication after the complete run succeeds.
Keep the original artifact for interrupted publication retries as described below.

Publication makes sure that the bundle's tag, source, package, manifest,
checksums, and qualification agree before passing the same artifact ID to `publish`.
It publishes that qualified package without rebuilding it.
Qualification restores the tested package and exact dependency builds with an
empty cache and runs the release smoke scenarios.
It also requires the full installed suite, real container acceptance, pip checks,
and independent compatibility comparisons from ADR 0018.
Capture follows successful test groups and verifies their shared package,
fixture source, and dependency manifest identities.

The publish job uploads the same artifact to the `MOMA-AUH` Anaconda.org channel
or downloads and verifies an identical existing distribution.
It creates another fresh environment from the published channel and repeats those smoke
checks. A failed upload or published-package check fails the release
workflow; do not claim publication from a successful build alone.
The smoke runner includes unresolved submission, `recover`, preview, and retry,
checking that successful siblings and original submission evidence survive.
The workflow verifies the downloaded artifact's SHA256 before upload and matches
the fresh installation's Conda metadata to that same artifact afterward.
The independently solved channel installation proves published package identity.
It does not replace the captured and reconstructed dependency environment.
Download `gwflow-publication-evidence` from the successful publication run to obtain
the three public release assets under `assets/` and the separate
`publication-attempt.json` record of this attempt. Download `gwflow-conda-release`
from the selected release qualification run to obtain the original flat bundle.
Pre-1.0 and prerelease versions do not establish a stable baseline.

After the tag workflow has successfully uploaded and installed the published
package, prepare the GitHub release notes for that existing tag. For a final
version, including pre-1.0 versions, use the draft that the workflow creates with
its checked attachments. For prerelease versions, create a GitHub prerelease and
attach the three files from `gwflow-publication-evidence`. Follow the previous
release notes' style: a short overview, a Highlights list, relevant compatibility
and deployment limits, and the verified setup and publication result. Link to the
tagged README and validation record, and to the MOMA-AUH Anaconda.org package.
Keep each prose paragraph and list item on one source line in the notes file.
GitHub release descriptions display source newlines as line breaks, including
newlines after links. Use blank lines between paragraphs. Preserve separate
lines for headings, list items, and commands inside fenced code blocks.
Publish the reviewed draft only after its artifact checks pass. After stable
publication, follow the [baseline and status JSON consumer instructions](#stable-release-attachments).

For every published release, store the final notes in `docs/releases/<tag>.md`,
including patch releases and prereleases. Replace preparation text with the
verified publication results before saving the final copy. Keep the repository
copy and GitHub release description synchronized when either changes.

The `publish` job requires a repository Actions secret named
`ANACONDA_API_TOKEN` with permission to upload to the `MOMA-AUH` organization.
Store the token in GitHub Actions secrets, not in the repository. Until that
secret is configured, the reviewable build and tests can run, but the tag
workflow cannot complete publication.
Draft attachment preparation also uses the job-scoped GitHub token with
`contents: write`. It cannot create a missing tag. It does not publish the draft.

## Retry interrupted publication

If publication fails after upload, rerun the failed `publish` job for the same tag.
Keep the successful `verify` job and its selected CI run and artifact ID.
The command uses that same qualified package, dependency manifest, tag, and source commit.
It does not rebuild the package. If the selected artifact expired, recover that exact bundle before continuing an interrupted publication.
A new CI capture can contain different qualification evidence, even for the same source commit.

The command queries the exact Anaconda distribution before upload.
Only a confirmed absence permits an upload without replacement.
For an existing distribution, it checks the identity and downloads the package to compare its SHA-256.
Query failures, download failures, and conflicting bytes stop publication.
If an upload returns an error, the command accepts success only after the same remote verification passes.
It never forces replacement or accepts a filename alone.

Every retry creates a fresh channel installation and repeats fixture installation, smoke checks, and provenance verification.
The channel solve selects the tested version and build.
The command writes fresh provenance to `publication-attempt.json` in the successful run's evidence artifact.
This record describes the retry, including its verification context and solved versions.
`source_ci_run` identifies the selected CI bundle's run, separately from the publication attempt.
For Actions attempts, `workflow_run` identifies the publication workflow run.
For local attempts, `verification_context` is `local` and `workflow_run` is null.
It does not replace the qualified dependency manifest from CI.

Draft uploads start with the validation archive so its original provenance survives interruption.
On retry, the command downloads and verifies that archive against the selected CI bundle.
Every original CI metadata file must match byte for byte, and the package and provenance identities must match.
The command preserves the earlier archive and uploads only missing, matching assets.
The archive's `publication.json` records the earlier successful verification, while `publication-attempt.json` records the fresh retry.
A published GitHub release remains immutable.

If package or attachment evidence conflicts, inspect the named distribution or asset and the selected CI bundle.
Do not force an upload, delete conflicting assets, or publish the draft to bypass the failure.
Older attempts can leave `SHA256SUMS` without its archive.
If regenerated bytes do not match those checksums, recover the original archive from that attempt's evidence before retrying.
Upload that original archive only after its checksums and bundle identities pass `release_artifacts.py unpack`.
An unavailable original archive or a different qualified bundle requires investigation rather than replacement.

For a local maintainer retry, use the release checkout and the exact downloaded CI bundle.
Keep the publication credentials available and choose a fresh output directory:

```sh
python tests/publish_release.py \
  --bundle conda-dist --tag TAG --source SOURCE_COMMIT \
  --repo MOMA-AUH/gwflow --source-ci-run SOURCE_CI_RUN_ID --local \
  --output release-evidence
```

`SOURCE_COMMIT` must be the full commit SHA.
`SOURCE_CI_RUN_ID` must be the positive numeric ID of the successful release qualification run that supplied this exact bundle.
Use the run selected by the successful `verify` job.
Do not substitute the publication run ID.
`--local` explicitly records local verification and requires no Actions environment variables.

Before upload or draft changes, the command validates these inputs and checks
that the source run was successful trusted release qualification in this repository at this exact commit.
Without `--local`, `GITHUB_REPOSITORY` must match `--repo` and `GITHUB_RUN_ID`
must identify the Actions publication run. The release workflow supplies these values.
The qualified bundle checks verify its source and bytes. Use the exact selected
run's downloaded bundle: this command does not download its CI artifact again
to compare the two captures.

The command stages intermediate files in a fresh temporary directory on each attempt.
A failed check or attachment upload leaves no completed local output directory.
If output copying itself fails, retain that partial evidence and choose another output directory.
Final publication of the checked draft remains a separate step, performed
manually or by the release assistant after release-note agreement.

## Stable release attachments

Final tags of the form `vMAJOR.MINOR.PATCH`, with a major version of at least one,
are eligible for stable preservation. This includes patch releases from v1.0.0
onward. Pre-1.0 tags, release candidates, development versions, and GitHub
prereleases do not establish stable baselines. A draft is not a published baseline.
This procedure does not choose a next version or extend the v1.0.0 scope.

After the published-channel identity check passes, the workflow retains three
files on the matching non-prerelease GitHub draft:

- The exact tested and published `gwflow-*.conda` package.
- `gwflow-VERSION-validation.tar.gz`, containing the validation records.
- `SHA256SUMS`, covering the package and validation archive.

The archive contains the original `runtime.explicit.txt`, `runtime.json`,
`qualification.json`, `release.json`, `publication.json`, and inner `SHA256SUMS`.
Their bytes remain unchanged. The inner checksums cover the original qualified
bundle, including the separate package. The native manifest remains usable for
runtime restoration after unpacking. The publication record proves that the
channel package matches the tested package. The archive uses fixed timestamps
and file attributes so the same records produce identical archive bytes.

The tool rechecks qualification and publication identities before any GitHub
operation. It downloads existing draft assets and accepts them only when their
bytes match. It never replaces a different asset or mutates a published release.
If attachment preparation fails, inspect the failure before publishing the draft.
Do not bypass the failure by uploading different files or removing checks.

Before publishing the draft, download its three attachments into an empty
`DOWNLOADED_ASSETS` directory. Use the intended tag and full source commit below;
`RESTORED_BUNDLE` must not exist yet:

```sh
python tests/release_artifacts.py unpack \
  --bundle DOWNLOADED_ASSETS --output RESTORED_BUNDLE \
  --tag TAG --source SOURCE_COMMIT
```

This checks both checksum lists, safe archive contents, qualification, and
publication identity before exposing the restored bundle. Review the notes, then
publish the draft. The GitHub release retains these assets after Actions artifacts
expire. CI downloads the three pinned assets and unpacks them before restoring a
stable runtime.

After successful stable publication, update the latest reference in
`docs/validation/compatibility/baseline.json` through a normal PR. Record the
published version, source commit, and every attachment URL with its expected
SHA-256 checksum. Use descriptor schema version 2 and the `assets` mapping
documented in [pinned selection](validation/compatibility/README.md#select-pinned-releases-in-ci).
Retain `stable.original` and update `stable.latest`. For the first stable
publication, replace `stable: null` with both references to that release and an
empty `intermediate` array. The selector runs identical original/latest references
once. Do not select a draft or prerelease,
invent historical artifacts, or treat the provisional source comparison as an
independent preserved environment. See [ADR 0018](adr/0018-preserve-independent-compatibility-environments.md).

Before preparing another candidate, merge this descriptor PR with passing CI.
Reviewers must compare its latest pin with the last successful stable publication.
Do not update the pin merely because a tag or draft exists. CI intentionally reads
the checkout's pins without discovering releases, so this review enforces freshness.
An old-commit rerun keeps its historical selection and cannot prove coverage of
later releases. Dependency deletion upstream can still prevent exact restoration.
Follow the [recovery procedure](validation/compatibility/README.md#recover-missing-dependencies)
without silently replacing dependencies or marking an unperformed comparison passed.

After v1.0.0 publication, compare the preserved status JSON consumer with the
published schema. Follow the [consumer snapshot procedure](validation/compatibility/README.md#preserved-json-status-consumer)
to record the release in the consumer descriptor and preserve the original assertions.

Stable compatibility covers forward upgrades of valid completed and incomplete
work with all affected jobs inactive. Keep workflow and storage paths unchanged.
It excludes live upgrades, mixed-version workers, relocation, and downgrades.
The comparisons do not broaden the [operating contract](operating.md).

Current-candidate CI exercises the same preparation and transfer checks after
real runtime qualification. Controlled release fixtures test stable attachments,
failed qualification and provenance, byte preservation, and non-stable cases.
These checks use no real release or tag publication. Keep package archives,
dependency manifests, caches, and raw logs outside Git history. This procedure
adds no dependency archives, release images, or installation method.

## Repackage an existing pre-1.0 release

For a mutable, published pre-1.0 final release with the old seven-file layout,
`tests/migrate_release_assets.py` can create the three-asset layout without
rebuilding the package or changing its tag. Published stable baselines and
immutable releases are excluded. This maintenance operation removes the five
loose metadata attachments, so their old download URLs stop working. Update
release notes to link to the archive before applying it.

Save the revised notes in `build/validation/release-assets/notes.md`. Preview the
migration with the intended repository, tag, and full source commit:

```sh
python tests/migrate_release_assets.py \
  --repo MOMA-AUH/gwflow --tag TAG --source SOURCE_COMMIT \
  --backup build/validation/release-assets/backup \
  --notes-file build/validation/release-assets/notes.md
```

The preview saves the original assets and release metadata, verifies GitHub's
asset digests, and confirms that unpacking preserves every original byte.
Repeat the command with `--apply` to upload and verify the archive, replace the
outer checksums, update the notes, and remove the loose metadata. The package
attachment is never replaced. The tool downloads and verifies the final assets.
If interrupted, rerun with the same backup directory and notes file. Keep the
backup under the ignored `build/validation/` directory until the migration has
been checked.

## v0.8.0 acceptance scope

The release plan below was agreed on 2026-10-16 and retargeted from v1.0.0 to
v0.8.0 on 2026-10-18. It records the release requirements. Feature delivery is
recorded in [ADR 0014](adr/0014-make-terminal-status-interactive-by-default.md),
and candidate checks and limits in the [v0.8.0 validation record](validation/v0.8.0/acceptance.md).
The [release notes](releases/v0.8.0.md) are prepared for publication after the tag
workflow succeeds. v0.8.0 remains a pre-1.0 release;
the future v1.0.0/1.x compatibility policy does not become a v0.8.0 guarantee.

v0.8.0 targets the maintainer's production pipelines on the current
Linux/Slurm/Apptainer infrastructure, with local workers for development and
testing. Independent adoption across a broader range of deployments is not a
release requirement.

### Agreed work and order

1. Make command tracking mandatory in managed workflows and reject
   `use_spec_hashes=false` with guidance to remove the setting
   ([ADR 0011](adr/0011-track-command-changes-by-default.md)). Keep explicit
   `gwflow run TASK --force` for untracked changes, add no Reuse key, and preserve
   cleanup's existing meaning
   ([ADR 0012](adr/0012-use-explicit-force-for-untracked-changes.md)).
2. Add `gwflow recover TASK` for unresolved submissions, following the operator
   assertion, whole-Task inactivity, current-attempt scope, evidence preservation,
   and partial-work recovery contract in
   [ADR 0013](adr/0013-provide-explicit-recovery-for-unresolved-submissions.md).
   It takes no additional arguments or flags, asks no interactive confirmation,
   and submits no jobs.
3. Review and settle final CLI terminal presentation against those behaviors,
   as described below.
4. Retain the installed compatibility journeys as regression checks and
   preparation for the future stable baseline
   ([ADR 0010](adr/0010-preserve-public-interfaces-and-completed-work-through-1-x.md)).
   Check public interfaces, completed results after work cleanup, valid partial
   computation, and interrupted-installation recovery with jobs confirmed
   inactive. Record the exact tested baseline and candidate without promising
   compatibility for untested pre-1.0 releases. v0.8.0 publication does not
   establish the future v1.0.0 baseline. Reconcile the glossary's Completion
   semantics with the managed implementation and document upgrade and recovery
   procedures.
5. Complete the automated, installed-package, and publication checks for release.

Broader platform support, structured JSON output, storage relocation, and
unrelated refactoring are outside this release scope. Internal fixes necessary
to meet the agreed guarantees remain included.

### Release acceptance

Automated tests and the existing examples are the release acceptance basis,
alongside the installed-artifact and publication checks described above.
Representative pipeline validation on the actual cluster is follow-up work,
not a gate for v0.8.0. Release evidence must distinguish the automated checks
performed for the candidate from historical live-cluster evidence; passing the
former does not establish that the candidate passed a representative production
pipeline on Slurm.

CI runners must have no access to the production cluster. The maintainer ruled
out a cluster-connected runner on 2026-10-18 because this is a public repository.
Automated backend coverage uses local workers and the Slurm adapter with
controlled replacement Slurm commands. Interactive presentation validation uses
a 100-Task/1,000-job captured workload. Functional and resource-bound checks run
in CI; reproducible performance measurements are automated and recorded
separately, without tight wall-clock thresholds gating ordinary CI or requiring
the maintainer to collect benchmark results manually. These checks do not replace
or claim representative production-cluster validation.

Final CLI terminal output must be settled before v0.8.0. The agreed decisions
are recorded in ADR 0014; the maintainer approved the ten implementation slices
and validation requirements on 2026-10-18 in
[issue #213](https://github.com/MOMA-AUH/gwflow/issues/213)
within the agreed release plan. The review covers layout,
wording, colors, grouping, progress, verbosity
of reports, and error/recovery guidance. On 2026-10-17, the maintainer expanded
this scope to include interactive status, now targeted for v0.8.0, defaulting to
that view in an interactive terminal, with `status --static` for one formatted report,
`status --plain` for one undecorated report, and automatic plain static output
when redirected or piped
([ADR 0014](adr/0014-make-terminal-status-interactive-by-default.md)). This
intentionally revises the earlier presentation-only restriction. Task-selection
semantics and ordinary execution safeguards remain in force. The v0.8.0 TUI is for
inspection, with manual status refresh, in-app logs and history, and optional
live log following; run and cancel remain ordinary commands, exposed through
copyable command hints. All ten approved implementation tickets are required
blockers of release preparation #217. All ten are now merged with required CI;
candidate validation and publication remain separate from that feature delivery.
