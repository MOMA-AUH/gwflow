# Operating and upgrading managed workflows

Use this guide for routine changes, cleanup, unresolved submissions, and version
upgrades. Commands below use `align__sample_a` from the [quickstart](../README.md).
Replace it with the affected Task's exact name. Run commands in the workflow
directory with its configured environment. This guide and the [reference](reference.md)
describe the current checkout. For a released installation, consult the guides
in the matching tag.

## Compatibility boundary

Each pre-1.0 release supports its own documented authoring interface and record
format. See the [compatibility evidence](validation/compatibility/README.md)
for the historical pre-1.0 checks and the current stable upgrade comparisons.

The stable upgrade contract starts at v1.0.0. Forward upgrades within 1.x
preserve the public authoring API and CLI. An unchanged workflow can reuse
completed Tasks with valid records and retained outputs after cleanup of
internal intermediates. A valid inactive partial attempt keeps successful
computation across retries, Repair, and recovery of interrupted result
installation. The upgrade itself requires neither recomputation nor manual
record conversion. See [ADR 0010](adr/0010-preserve-public-interfaces-and-completed-work-through-1-x.md).

Before changing the environment, finish or cancel all affected computation and
lifecycle jobs, including queued jobs. Use scheduler or worker records to make
sure that every affected job is inactive. Follow the [upgrade procedure](#upgrade-with-all-jobs-inactive)
for commands and unresolved submissions. The contract excludes live upgrades,
mixed-version frontends and workers, downgrades, storage relocation, and adoption
of unowned data.

The supported validation profile is Linux and Bash, Python 3.12, gwf 3.0.0,
local workers or Slurm, and deployment-provided Apptainer 1.5.4 for containers.
Run a workflow's frontend commands on one physical frontend. Jobs and the
frontend must see the same configured storage and image paths; storage must
provide coherent record visibility and atomic directory rename on the relevant
filesystem. Broader environments are unverified. See
[storage requirements](reference.md#storage) and the
[validation guide](validation/README.md) for deployment details and evidence.

When configuring workflows with separate managed bookkeeping on a shared
filesystem, give each store its own tree of retained results. Using sibling
`results_root` directories prevents one store from removing another's results
during a forced run. See [result directory ownership](reference.md#result-directory-ownership)
for an example and the scope of gwflow's ownership checks.

The first submission records the scheduler directory alongside the managed
run's storage ownership. This is the resolved directory containing the workflow
file selected by `--file`. A symlink to the file in a different directory
selects the directory containing the link. A symlink to the directory itself
resolves to the same scheduler directory.

Use a workflow file in the recorded directory for subsequent submissions and
`run --dry-run`. If the directories differ, gwflow reports the directory to
use before it changes a Task or submits a job. Inspection and previews before
the first submission leave the choice open. For a run created by a version
that did not record this directory, use its original workflow directory for
the first submission after upgrading. Recovery through another workflow file
can still use the original Submission's recorded scheduler evidence.

## Private registry access

If a Task uses a private registry image, configure Apptainer on the frontend
under the account that runs `gwflow`. For example, replace `USERNAME` with
your registry username to log in to GitHub Container Registry.

```sh
apptainer registry login --username USERNAME docker://ghcr.io
```

At the prompt, enter a GitHub personal access token (classic) with
`read:packages` and access to the image. Apptainer uses this login for both
`docker://` and `oras://` pulls from GitHub Container Registry.
[GitHub token permissions](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry#authenticating-with-a-personal-access-token-classic)
and [Apptainer registry authentication](https://apptainer.org/docs/user/1.5/registry.html)
describe the available credentials.

Before pulling private images, choose a cache directory only your account can
access on the shared filesystem. Filesystem permissions control who can read
the downloaded SIF. Workers use that shared path, including when the registry
is offline. See [image cache configuration](reference.md#containers).

## Local execution with gwf 3

Start `gwflow workers` from the resolved workflow directory, in the frontend's
environment. Use the same global `--file` option when selecting another workflow.
Each directory selects its own scheduler through a Unix socket. TCP host and port
options are removed. Remove retired `backend.local` configuration before running
local commands. See [backend configuration](reference.md#executable-discovery-and-backends).

When you set `Workflow(working_dir=...)`, relative work and results paths use
that directory. The scheduler keeps job stdout and stderr under `.gwf/logs`
beside the workflow file used for submission. A workflow file in another
directory that uses the same managed store can read these streams with
`gwflow logs` or interactive `gwflow status`, including earlier Submissions
in the Task's history. Both commands use the directory recorded for a local
Submission when available, then the store's recorded scheduler directory.
Use `gwflow logs TASK --details` to see the paths. For older jobs whose store
and Submission records both lack a scheduler directory, open the logs through
the original workflow directory.

Set budgets explicitly when several workflows share a machine. For example,
`gwflow workers -n 2 --max-memory 4g` budgets two requested cores and 4 GiB.
A two-core job uses the full core budget. Separate workflow schedulers have
independent budgets and do not share unused capacity. Memory reservations and core
requests control scheduling, without enforcing actual process resource use.

Local jobs default to one hour. This includes preparation and completion, so long
input preparation or result transfers need explicit overrides. Workflow defaults
apply to all jobs. Task defaults and target options override computation only.
`preparation_defaults` and `completion_defaults` override their respective lifecycle
jobs. An effective `walltime=None` restores the one-hour default. See
[resources and walltime](reference.md#local-resources-and-walltime) for examples.

Use `gwflow workers` for managed execution and confirmed descendant termination.
An ordinary `gwf workers` scheduler cannot provide these guarantees. Timeouts and
Cancellation require termination evidence before retry or cleanup becomes safe.
Local logs are written during execution, but visibility depends on program and
runner flushing. Live following cannot make buffered output appear immediately.

Recovery checks the scheduler in each local Submission's recorded workflow
directory, including when you select Slurm or load another workflow file.
A queued or running job with the exact Submission name blocks whole-Task
recovery. A retry through Slurm checks again before admission, even after an
earlier recovery assertion. If the admitting scheduler is unavailable, gwflow
can use its durable termination receipts. For unresolved jobs, independently
establish whole-Task inactivity before invoking `gwflow recover TASK`.

The gwf 3 cutover does not migrate old workflow state. Keep the old environment
for supported inspection or cleanup of earlier runs, with all affected jobs
inactive before changing environments. Start new gwf 3 runs in separate workflow
and storage locations. The upgrade procedure below applies only to supported
baseline and candidate combinations.

## Slurm Submission identity

gwflow compares the full Submission name before attributing Slurm state to a
recorded job. Slurm can reuse numeric job IDs. Matching numbers alone do not
identify the original Submission. A truncated name or Public job name does not
establish identity either.

Observations use `squeue` and batched `sacct` queries on the local cluster.
The internal queue query ignores the operator's `SQUEUE_*` display settings
and `SLURM_CLUSTERS` selection.
gwflow shares these results within each inspection. Verified states carry the
exact Submission identity in memory. The numeric-only gwf terminal cache is
ignored, including entries written by earlier frontends. No cache migration is
performed. If accounting is disabled, only visible queue records supply state.

By default, `gwflow -b slurm run` trusts the IDs Slurm just acknowledged for
fresh attempts in the same run. Once gwflow has saved every producer's
Completion acknowledgement, it submits consumer preparation with all those
IDs as mandatory `afterok` dependencies. Computation waits for preparation,
and Completion waits for computation. For a Composite Task, preparation waits
for the children and Completion waits for preparation. These jobs need no
additional frontend producer queries. Workers still check producer attempts,
inputs, Retained outputs, checked Completion and required record compaction.

Before each consumer job, gwflow checks the selected producer attempt,
current and archived Submission identities, earlier submissions and saved
Completion acknowledgement under one producer record lock. It releases
the lock before checking another producer or contacting Slurm. Unchanged
files can share decoded JSON during this run. A recorded Completion failure
stops admission.

If a producer fails or Slurm recycles its ID after acknowledgement, you may
learn about it later. Dependent jobs may already be submitted and can stay
pending. Check `gwflow status` and cancel blocked jobs if necessary. A rejected
submission or lost acknowledgement interrupts the run. The local cluster
must return a single positive decimal job ID from `sbatch --parsable`.
An empty or malformed response, or an ID qualified with a cluster name,
leaves acceptance unconfirmed. Inspect the reported Submissions before retrying.

Use `gwflow -b slurm run --strict-admission` to catch failures or changed
identities before each consumer job, especially on clusters that recycle
IDs quickly. This costs extra scheduler queries. Both modes keep earlier
submission and replacement checks. Mixed or inherited dependencies, retries,
resumed attempts, ambiguous acknowledgements and dependency overrides in
`slurm_args` use the full checks. Local execution is unchanged.

For each full check, gwflow checks earlier submissions first, then takes a
fresh Slurm queue snapshot and requests accounting for the producer IDs in
batches of up to 1,024. This also applies when a local consumer needs results
from Slurm. Each producer must satisfy its own identity and Completion checks.

Missing history, unreadable queries, and contradictory names leave activity
unresolved. They cannot establish inactivity or authorize Cancellation.
Independent checked Completion remains valid, including when another job has
the old ID. Existing operator recovery assertions keep their documented meaning.
If an incomplete Task stays unresolved, inspect its full Submission names and
establish whole-Task inactivity before using `gwflow recover`.

Recovery refuses the whole Task when the queue shows an exact Submission name
from its current attempt as queued or running. This includes earlier submissions
within that attempt, even if accounting failed or the frontend lost the job ID
acknowledgement. Selecting the local backend still checks the admitting Slurm
scheduler. A local retry checks again before replacing execution identities.
Both `gwflow status` and `gwflow run --dry-run` check the admitting scheduler
when planning a retry. If Slurm has lost the failed Submission's history and
there is no recovery assertion, both commands identify the unresolved
Submission and report a blocked Next action.
If a failed worker's Submission is still `COMPLETING`, wait for it to leave
the queue. A later observation of that Submission can block a retry even after
an earlier recovery assertion.

Safe Cancellation requires `scancel` 24.11 or newer and a controller that supports
the filtered `kill_jobs` request. gwflow passes the numeric ID and exact name
together through `scancel --verbose --ctld --name=SUBMISSION ID`.
The controller applies the identity filter when it acts on the request.
This protects against ID reuse after the frontend observation.
gwflow removes ambient `SCANCEL_*` and `SLURM_CLUSTERS` overrides for this request.
Federation, job arrays, heterogeneous jobs, and job-step IDs are outside this
managed cancellation contract.

An older or unrecognized client produces a refusal before any request.
A controller that rejects the filtered request produces a failed receipt.
Update the deployment to supply this capability. gwflow never retries with a
bare numeric ID. Mixed selections continue with independently identified jobs
and return a nonzero exit code if any Cancellation remains incomplete.
Dry runs send no cancellation requests, and accepted requests do not establish inactivity.

The implementation was checked against deployment-provided Slurm 25.11.6 and
its published source. The
[client sends both filters](https://github.com/SchedMD/slurm/blob/slurm-25-11-6-1/src/scancel/scancel.c),
the [controller holds the job write lock](https://github.com/SchedMD/slurm/blob/slurm-25-11-6-1/src/slurmctld/proc_req.c),
and the [job manager compares full names](https://github.com/SchedMD/slurm/blob/slurm-25-11-6-1/src/slurmctld/job_mgr.c).
The same filtered client path exists in
[Slurm 24.11](https://github.com/SchedMD/slurm/blob/slurm-24-11-0-1/src/scancel/scancel.c).
Controlled CLI tests exercise the race without contacting a production scheduler.
See Slurm's [accounting](https://slurm.schedmd.com/sacct.html) and
[cancellation](https://slurm.schedmd.com/scancel.html) references for ID reuse and filtering.

## Command changes and untracked changes

Managed workflows always track computation commands. Changing command text
requires a fresh whole-Task attempt, subject to activity and ownership checks,
even when a harmless edit would produce identical results. No opt-in is needed.
An explicit `use_spec_hashes=false` configuration is rejected; remove it in the
workflow directory:

```sh
gwflow config unset use_spec_hashes
```

Package, tool, parameter, or environment changes that leave tracked declarations,
commands, image dependencies, and file observations unchanged do not invalidate
Reuse automatically. Identify the Tasks whose computation must change, then
preview and request force explicitly:

```sh
gwflow run align__sample_a --force --dry-run
gwflow run align__sample_a --force
```

For a composite, choose the smallest subtree affected by the change. To
recompute every child in the [packaged Pair example](#run-the-packaged-pair-example),
including any children nested inside other composites, run

```sh
gwflow run Pair --force --dry-run
gwflow run Pair --force
```

If only Join needs to repeat its computation, use its qualified name instead.

```sh
gwflow run Pair/Join --force --dry-run
gwflow run Pair/Join --force
```

Join can reuse valid inputs. Selecting Join alone leaves Pair's Completion
and downstream readers for a later run. Forcing a reader such as Outside can
reuse a valid Pair. Preview lists previous results that would be removed.
Only ordinary Tasks own those results. Shared directory prefixes stay in place.
`gwflow run --force` selects every declared Task. Force still respects unresolved
submissions, activity, ownership, and consumer protections.

The preview names the full Execution scope and planned job/receiving-Task counts.
An actual run shows its plan, confirmed backend acceptances, and final outcome.
The terminal submission bar includes preparation and completion jobs; it does
not measure completed computation. If submission is interrupted, accepted jobs
may continue. Use the failed or uncertain submission identities in that receipt
to investigate; `run --details` requests all receipts for an invocation. Do not
repeat a mutating run merely to obtain earlier diagnostic output.

If initial managed storage setup fails, resolve the reported storage problem,
then rerun `gwflow run`. You can inspect the workflow with `gwflow status` or
`gwflow run --dry-run` first. Setup admits no jobs until ownership and Task
initialization records are valid. This retry needs no `recover` command or
manual deletion of bookkeeping. Existing files without valid ownership evidence
remain protected from adoption.

A fresh attempt removes the selected Task's previous retained results before
replacement jobs are submitted. Immediately before removing each result directory,
gwflow checks the preceding attempt and consumers of those results again, including
consumers outside the Execution scope. If activity reappears after a fresh attempt
has been selected, its initialization stops and the previous results remain in
place. Once the conflict clears, an ordinary run resumes the selected attempt.
If accounting for an earlier failed Submission has expired, investigate every
job in the Task named in the refusal, including that exact Submission. Once you
have independently confirmed whole-Task inactivity, run `gwflow recover TASK`,
inspect `gwflow run TASK --dry-run`, and resume with ordinary run. Recovery
records the earlier Submission and attempt identity in the selected attempt.
If a downstream consumer blocks replacement, investigate and recover the named
consumer before resuming the producer.
A later failure after removal does not restore those results.
When downstream consumers are considered by a later run, the changed producer
attempt requires them to start fresh even if the new files have identical
metadata. Let the producer's work settle, then preview and run the consumers or
the whole workflow. See the [force rules](reference.md#lifecycle-and-recovery),
[mandatory-tracking decision](adr/0011-track-command-changes-by-default.md), and
[untracked-change decision](adr/0012-use-explicit-force-for-untracked-changes.md).

## Clean completed work

After the Task is reusable, inspect eligible disposable work before deleting it:

```sh
gwflow status align__sample_a
gwflow clean align__sample_a
gwflow clean align__sample_a --delete
gwflow run align__sample_a --dry-run
```

The preview summarizes eligibility and says no files were removed. Under each
Task, review the outcome/reason, full attempt UUID, workspace, staging group, and
owned staging paths, including kept older work. Use `--plain` for an undecorated
report. Deletion distinguishes newly removed work from already removed or kept
work; interrupted deletion retains known removals and unconfirmed paths. Repeat
the same deletion command only after investigating the error.

For a Composite Task, `gwflow clean Pair` includes the whole subtree.
Review each file under its ordinary owner and attempt. Adding `--delete`
also removes eligible Internal Retained outputs. For example,
`gwflow clean Pair/Join --delete` can remove Join's diagnostics while
keeping the public summary. After Pair and all readers finish successfully,
`gwflow clean Pair --delete` can also remove the files Left and Right supplied
to Join. An unchanged Join remains reusable. After editing Join's command,
use `gwflow run Pair/Join --dry-run --details` to see which cleaned inputs
need recovery. Running Join restores them automatically. If the preview
shows Repair and Deferral, run again after Repair finishes to reassess the
readers. See [composite cleanup](reference.md#composite-cleanup-preview)
for how to resume an interrupted cleanup and plan recomputation.

When Slurm admitted a Task's jobs, cleanup and forced replacement check those
Submissions with Slurm even if you select the local backend. A completion job
can still be active after it installs the retained results. Wait for the job to
stop, or restore access to Slurm if the activity check fails, then retry.

Cleanup preserves public results, logs, and the bookkeeping needed for Reuse.
An unchanged Task can remain reusable and provide inputs to a newly added
consumer after cleanup. Cleanup gives up intermediate files that could otherwise
Repair missing or damaged retained results; without valid repair sources,
invalid results require fresh computation. Keep results and `.gwf/` bookkeeping
together. See [cleanup](reference.md#cleanup).

## Run the packaged Pair example

Use the [local development installation](validation/README.md#local-checks)
from this checkout, including the report-task package. The
[text report](reference.md#packaging-a-text-report) needs no container.
Start in the repository root with a new example directory.

```sh
mkdir -p build/validation
mkdir build/validation/pair
cp tests/fixtures/packaged_tasks/pair-workflow.py build/validation/pair/workflow.py
cd build/validation/pair
printf 'hello\n' > input.txt
printf 'extra\n' > extra.txt
gwflow config set backend local
```

In another terminal, enter the same example directory in the same environment
and run `gwflow workers -n 2`. Leave the workers running. In the first terminal,
run Pair and check that the first two lines of the summary share a batch ID.

```sh
gwflow run Pair --dry-run --details
gwflow run Pair
gwflow wait Pair --interval 1
cat results/Pair/Join/summary.txt
gwflow status 'Pair/*' --json
gwflow clean Pair/Left
```

To browse the same workflow, run `gwflow status Pair`. Press Right to see
Left, Right and Join. Enter opens the highlighted Task's own jobs. Use
`gwflow status Pair --static` for a complete tree. Pair shows the combined
target counts for Left, Right and Join in both status and live wait.
The JSON command above
matches the children directly. `gwflow status Pair --json` reports Pair
alone with its two Lifecycle jobs counted in progress.

The preview lists Left's data, index and unused diagnostics as eligible.
Deleting them also discards eligible work that could supply Repair. Leave
the files in place if you need that option. To continue the example, delete
them and check the receipt on a second pass.

```sh
gwflow clean Pair/Left --delete
gwflow clean Pair/Left --delete
gwflow status Pair --json
gwflow wait Pair
gwflow run Pair
```

The second receipt reports the files already removed. These checks and the
unchanged run leave them absent. Right's text and Join's report stay in place.
Append these lines to `workflow.py`.

```python
from report_task.pair import Outside
gwf.task(Outside(pair.outputs["report"]))
```

```sh
gwflow run Outside
gwflow wait Outside --interval 1
cat results/Outside/text.txt
cat trace.txt
```

Only Outside computes. It reads the original report. Now change the Pair
registration to `pair = gwf.task(Pair("input.txt", "extra.txt", index_first=True))`.
This changes Join's command to put the index first.

```sh
gwflow run Pair --dry-run --details
gwflow run Pair
gwflow wait Pair --interval 1
gwflow status 'Pair/*' --json
gwflow logs Pair/Left --history --details
cat results/Pair/Join/summary.txt
cat trace.txt
```

One fresh Left attempt supplies both inputs and also writes new diagnostics.
Check the matching new batch IDs, the unchanged Right attempt ID and the
two entries each for Left and Join in the trace. Outside still has its
previous result. Its next run will read the new report.

To try the nested version, repeat setup in a separate directory with
[`pair-batch.py`](../tests/fixtures/packaged_tasks/pair-batch.py) as
`workflow.py`. Run and wait for `Batch`. Preview
`gwflow run Batch/Pair__A --force --dry-run` to see the shared standalone
Left reused. Forcing that Pair leaves the other Pair alone. Run Batch
again to record Completion with the new child attempts.

## Resolve an unresolved submission

In terminal status, press Enter on a Task and Tab from Jobs to History. Select
a job or historical submission and press `l` for stdout/stderr. These reads do
not query the scheduler or refresh workflow status. Use `u` to reload the open
evidence and `r` to inspect the workflow again. The log remains tied to its exact
submission after a retry; a notice identifies changes to current work. Missing
logs and read failures stay visible, with previously read text preserved. See
the [browser reference](reference.md#status-views-and-progress) for paging and
read limits.

Use uppercase `F` to follow that submission's log. Following starts off, checks
about once per second, and recovers visibly from replacement, truncation, and
temporary read failures. Scrolling upward or Home pauses it; `F` resumes, while
End only jumps to latest. Leaving the log stops following and retries. Workflow
status still changes only when you press `r`.

An interrupted admission, missing acknowledgement, or unavailable scheduler
history can leave work blocked. Start with the normal diagnostics:

```sh
gwflow status align__sample_a --details
gwflow logs align__sample_a --details
gwflow logs align__sample_a --history --details
gwflow run align__sample_a --dry-run --details
```

Use the reported submission names, backend IDs, logs, and scheduler or worker
records to investigate **all computation and lifecycle jobs in the Task**,
including queued preparation and completion jobs and earlier retries in its
current attempt. A failed Task can still have a running sibling. An `UNKNOWN`
state or missing scheduler entry alone does not establish inactivity. If a job
can still run, finish it or request cancellation and independently confirm that
it has stopped. When sufficient backend or execution evidence becomes available,
inspect the preview again; ordinary run can reconcile those submissions.

Only after independently establishing that the whole Task is inactive, invoke:

```sh
gwflow recover align__sample_a
gwflow run align__sample_a --dry-run
```

Inspect the preview, then use `gwflow run align__sample_a` to continue eligible work.

`recover` takes one exact Task name, no extra arguments or recovery flags, and
asks no confirmation. **Invoking it asserts whole-Task inactivity**, including
when machine-verifiable evidence is unavailable. It refuses any observed queued
or running computation or lifecycle job in that Task, even an unrelated sibling.
It does not cancel jobs, submit jobs, or establish successful execution.

Recovery preserves original submission evidence, durably records the operator
intervention, and leads with the resolved count and your inactivity assertion,
then the full current-attempt UUID and exact submission receipts. Nothing
unresolved is an explicit no-op. If recovery is interrupted, confirmed receipts
remain visible and incomplete writes are marked unconfirmed. Investigate before
repeating recovery. For a Task removed from the workflow, restore its declaration
before preview/run. Recovery addresses all unresolved
submissions in the current recorded attempt, including earlier retries, while
leaving historical attempts unchanged. A resolution applies only to those
submissions; it cannot authorize later submissions or suppress newly observed
activity. The subsequent ordinary preview and run retain verified successful
work and decide what to retry, Repair, or finish. Input, command, ownership, and
consumer checks still apply; unchecked files do not become Completion evidence.
See [recovery details](reference.md#lifecycle-and-recovery) and
[ADR 0013](adr/0013-provide-explicit-recovery-for-unresolved-submissions.md).

## Upgrade with all jobs inactive

1. Coordinate a stop to new submissions for every workflow using the environment
   being changed. In the old environment, record `gwflow --version` and inspect
   `gwflow status '*' --details` and `gwflow logs '*' --history --details`. Status covers
   declared Tasks; logs and cancellation can also address recorded Tasks removed
   from the declarations. Check those Tasks' admitted jobs too.
2. Finish all affected work, or preview `gwflow cancel '*' --dry-run` and request
   `gwflow cancel '*' --details` to retain every per-job receipt from that
   invocation. Default reports summarize routine outcomes and keep failure or
   uncertainty identities visible. Confirm through scheduler or worker observations that
   **every affected queued or running computation and lifecycle job is inactive**.
   Cancellation requests alone are insufficient. Resolve uncertainty through
   investigation; do not infer inactivity from a failed Task, a missing ID, or a
   successful cancellation request.
3. Stop local worker processes after their jobs are inactive. Keep the workflow,
   bookkeeping, work, retained results, staging, and images at their established
   storage locations. Do not delete records, move storage, or run old and new
   frontends against it concurrently.
4. Install the chosen supported release in the environment used by the frontend
   and all affected jobs. Use the same gwflow version for frontend and workers.
   Review that release's compatibility and deployment notes; preserve the
   supported Python, gwf, and container-runtime constraints. Remove any explicit
   `use_spec_hashes=false` setting with `gwflow config unset use_spec_hashes`.
5. Verify `gwflow --version`, restart local workers if applicable, then inspect
   `gwflow status '*' --details` and `gwflow run --dry-run --details` before an
   ordinary `gwflow run`. Valid completed work should reuse; eligible partial
   work should retry or finish without repeating verified computation. Do not
   force solely because gwflow was upgraded. If unresolved submissions remain,
   follow the investigation and explicit recovery procedure above before running.

An earlier version's work cleanup never authorizes a missing Retained output.
After an upgrade a completed ordinary Task can still supply its retained
files to a new consumer. If someone later removes a file and the work that
could restore it has been discarded, the producer needs a fresh attempt.

For incompatible pre-1.0 records, use the matching old release for supported
inspection or cleanup and start new runs in separate workflow and storage
locations. Deleting bookkeeping alone cannot make old results adoptable. Keep
the old environment available for those runs; do not use an unsupported mixed
environment to repair them.

## What Completion and validation establish

Ordinary Task Completion requires successful checked computation for the accepted
inputs and installation of the complete retained-output set. A Composite Task
checks its inputs, mappings and successful child attempts. File existence, timestamps,
or scheduler success alone are insufficient. The Completion record supports
later Reuse after work cleanup. These checks do not certify scientific output
correctness, and metadata observations are not content hashes or input snapshots.
Every completion job also compacts its records automatically. Record compaction
preserves the logical evidence in one document and removes redundant metadata.
Success leaves at most two metadata files in one directory per attempt. Logs and
work, result, and staging data are outside this bound.

If a worker cannot check External inputs after preparation, inspect the job's
stderr for the cause. Resolve the file or producer record problem and preview
again with `gwflow run --dry-run --details`. If the plan shows `Finish`, an
ordinary `gwflow run` retries Completion on the same Task attempt and preserves
valid computation. A confirmed change against the Input baseline requires a
fresh attempt.

A compaction error fails the completion job and blocks dependent work, even when
retained outputs and Completion evidence are valid. Status reports
`record compaction unfinished`. After resolving the storage error, use
`gwflow run --dry-run --details` to inspect the retry, then `gwflow run`.
The retry preserves the attempt and valid computation. It does not recopy valid
installed results. Changed inputs or outputs still follow normal recovery rules.
There is no compaction flag or separate maintenance command.

Work cleanup keeps records compacted and preserves history. The same command
can also remove eligible Internal Retained outputs. Discarding work gives
up Repair sources. When sources remain valid,
Repair restores individual metadata temporarily and compacts it again on success.
Failed or interrupted Repair can leave individual records until retry succeeds.
Compaction does not establish scheduler inactivity or override known failure or
cancellation.

The [glossary](../CONTEXT.md) and [lifecycle reference](reference.md#lifecycle-and-recovery)
define these terms consistently.

The [compatibility suite](validation/compatibility/README.md) exercises installed
versions against unchanged storage, including completed and partial work.
Current automated local/container checks and historical live-Slurm observations
are identified separately in the [validation index](validation/README.md).
The validation records identify the tested versions and environments. They do
not establish representative production-pipeline acceptance on the actual cluster.
