# Reference

Start with the [runnable quickstart](../README.md). This guide covers the current
checkout; use `gwflow COMMAND --help` for the complete option list.

- [Authoring Tasks](#authoring-tasks)
- [Commands and reports](#commands-and-reports)
- [Containers](#containers)
- [Lifecycle and recovery](#lifecycle-and-recovery)
- [Cleanup](#cleanup)
- [Change tracking](#change-tracking)
- [Storage](#storage)
- [Compatibility](#compatibility)

## Authoring Tasks

Examples below use these imports and a managed Workflow:

```python
from gwflow import Task, Workflow, shell, task_template

gwf = Workflow()
@task_template
def hello_task():
    task = Task(inputs=[])
    write = task.target("write", inputs=[], outputs=["message.txt", "scratch.txt"])
    write << shell(
        "printf 'hello\\n' > {message}; printf temporary > scratch.txt",
        message=write.output("message.txt"),
    )
    task.retain("message", source=write.output("message.txt"), path="message.txt")
    return task

hello = gwf.task(hello_task(), alias="hello")
# hello.outputs["message"] is the named retained-output reference.
```

Every registered Task comes from a factory decorated with `@task_template`,
including one-off work. Register it with
`workflow.task(definition, *, key=None, alias=None, result_dir=None)`.
The prefix defaults to the factory's function name; `alias` supplies a different
prefix. An omitted key uses the prefix alone; a supplied key produces
`prefix__key`. For example, a factory named `duplex_mapping` and key `sample_A`
produce `duplex_mapping__sample_A`. Reordering registrations never changes names.
The examples below use aliases to keep their short inspection names.

Prefixes start with an ASCII letter or underscore and contain only ASCII
letters, digits, underscores, and dots. Keys allow the same characters, including
a leading digit or dot. Supplied aliases and keys must be nonempty strings;
whitespace, trailing newlines, and other characters are rejected without
normalization. Double underscores are allowed. Duplicate Task names and duplicate
public job names (`Task_name__local_target`) are authoring errors identifying both
declarations; qualification never repairs collisions. A Task name must also differ
from every public computation, preparation, and completion job name, regardless of
declaration order. For example, a Task named `sample__copy` conflicts with the
`copy` target in Task `sample`; `sample__gwflow_prepare` and
`sample__gwflow_complete` conflict with that Task's lifecycle jobs. The error
identifies the conflicting name and both Tasks and factories so the relevant alias,
key, or local target name can be changed. Local target and lifecycle job names
remain unchanged.

Each public job name and its exact Submission name must fit in one log filename,
including the `.stdout` or `.stderr` suffix. The generated identifiers,
separators, and stream suffix add 75 bytes to the public job name.
On a filesystem with a 255-byte filename limit, `Task_name__local_target`
can use up to 180 ASCII characters. The same limit applies to
`Task_name__gwflow_prepare` and `Task_name__gwflow_complete`.
If the log subdirectories span filesystems, the smallest filename limit applies.
If a name is too long, preview and run identify the job before submitting work.
Shorten the Task alias, Instance key, or local target name identified in the error.

Each factory call produces an independent definition, and registration snapshots
it. Later edits cannot change registered work. Nested decorated factories use the
outer factory's identity. Current declarations retain the module-qualified factory
identity and naming components separately from persisted work and Reuse checks.
Moving a factory between modules alone preserves Reuse, including after work
cleanup. Changing its generated Task name changes identity and never adopts the
old Task's results. The previous registration method has been removed.

A target runs in private staging under `work/`, with a private writable `TMPDIR`
by default. `Workflow(managed_tmpdir=False)` preserves environment-selected
`TMPDIR`. Plain command strings are literal shell text; `shell()` uses named
file placeholders, quotes each substituted path as one shell argument, and uses
`{{`/`}}` for literal braces. Do not quote the placeholders yourself. Fixed-name
outputs can be declared without being bound into the command.

Declare external files in both the Task boundary and each target that reads them:

```python
@task_template
def copy_task():
    task = Task(inputs=["input.txt"])
    read = task.target("read", inputs=["input.txt"], outputs=["copy.txt"])
    read << shell("cat {source} > {copy}", source="input.txt", copy=read.output("copy.txt"))
    task.retain("copy", source=read.output("copy.txt"), path="copy.txt")
    return task

gwf.task(copy_task(), alias="copy")
```

Relative input paths are Workflow-relative. Commands receive absolute declared
paths, including symlink aliases; files are read in place without automatic
copying or linking into work. Inputs must resolve to regular files outside this
Workflow's managed storage. Boundary declarations and target inputs are required
even when a command binds a file.

Connect Tasks through the retained names returned by registration:

```python
@task_template
def consumer_task():
    consumer = Task(inputs=[hello.outputs["message"]])
    read_message = consumer.target("read", inputs=consumer.inputs, outputs=["copy.txt"])
    read_message << shell("cat {source} > {out}", source=hello.outputs["message"], out=read_message.output("copy.txt"))
    consumer.retain("copy", source=read_message.output("copy.txt"), path="copy.txt")
    return consumer

gwf.task(consumer_task(), alias="consumer")
```

The consumer does not need the producer's filename or results root. Handles
expose retained public names only and belong to the Workflow that registered
them. Cross-Workflow handles, internal outputs from another Task, undeclared
bindings, and Task dependency cycles fail before submission.

Consumer attempts record their expected producer attempt identities before any
input is consumed. Preparation waits for checked Completion of those exact
attempts, including producer branches with no retained output; computation and
finishing recheck the association and input metadata. Existing files alone do
not satisfy this dependency. Independent Tasks remain concurrent, and submission
returns while producer work is still queued or running.

Adding a consumer after completed producers' disposable work has been removed
computes only the consumer. Their retained files and required bookkeeping must
remain intact. Detailed run previews show expected producers and relevant active
consumers, including queued preparation and finishing jobs. Persisted consumer
bindings still protect result replacement if that consumer is omitted from the
loaded workflow; removing a Python declaration does not end its admitted jobs.

### Running composite Tasks and their children

Use `CompositeTask(inputs=...)` to connect child Tasks in a decorated factory.
For example, the following factory can use the ordinary `copy_task` above
without changing it. The outer Workflow registers the composite in the same
way as an ordinary Task. This example passes one file through two levels.
For a Pair that combines files with Join, see the
[packaged text report](#packaging-a-text-report).

```python
from gwflow import CompositeTask

@task_template
def Inner():
    task = CompositeTask(inputs=["input.txt"])
    left = task.task(copy_task(), alias="Left", result_dir="source")
    task.retain("text", source=left.outputs["copy"])
    return task

@task_template
def Pair():
    task = CompositeTask(inputs=["input.txt"])
    inner = task.task(Inner())
    task.retain("report", source=inner.outputs["text"])
    return task

pair = gwf.task(Pair(), result_dir="reports")
```

With `input.txt` present and local workers running, preview the dependencies,
output mappings and planned jobs, then run the full subtree.

```sh
gwflow run Pair --dry-run --details
gwflow run Pair
```

Selecting `Pair` includes all its children and their required upstream Tasks.
Independent children can run concurrently. Selecting `Pair/Inner` runs only
that subtree and its prerequisites. A bare `gwflow run` assesses the entire
Workflow.

A composite has two Lifecycle jobs. Preparation checks its declared inputs
and the exact attempts of all immediate children, including children with
no exposed outputs. Completion checks them again and records the composition
and output mappings. Each level requires successful record compaction.
Seeing the summary on disk while another child runs does not establish
Completion. Rerun the same command after a failure to resume valid work.

An unchanged completed subtree submits no jobs. A change to a declared
input, child membership, output mapping or child attempt requires a fresh
composite attempt. Valid siblings remain reusable. This applies even when
you ran a child separately and it produced identical text. A retry or Repair
that preserves the child's attempt can restore validity without replacing
the composite attempt. Use `gwflow run Pair --dry-run --details` to compare
the recorded and expected attempts.

To run just Left, use its full name.

```sh
gwflow run Pair/Inner/Left --dry-run --details
gwflow run Pair/Inner/Left
gwflow status Pair/Inner/Left --json --details
gwflow logs Pair/Inner/Left --history
```

Selectors match whole qualified names, including the slashes. For example,
`'Pair/*Left'` matches the nested Left. Matching is case-sensitive and
overlapping selectors include each Task once. Every selector must match.
Selecting an ordinary child includes its required producers. Siblings outside
that dependency chain stay untouched and enclosing Tasks remain unfinished.
Rerun the same command after a failed computation to retry with valid work.
Selecting an ordinary Task at the top level works the same way.

Use `gwflow status Pair` to see Pair and all its descendants. If a child
blocks or fails, Pair's row names the responsible Task. Copy its qualified
name to inspect its jobs or preview a retry. For example, if Left fails,
inspect Left on its own, preview its retry, then check all of Pair's children.

```sh
gwflow status Pair/Inner/Left --details
gwflow run Pair/Inner/Left --dry-run
gwflow status 'Pair/*' --json
```

In human-readable status, a name or pattern matching a Composite Task selects
its whole subtree. Overlapping matches count once. Selecting only
`Pair/Inner/Left` shows Pair and Inner as context without counting them or
inspecting unrelated siblings. Status still checks required upstream Tasks to
explain blockers and recovery. Selecting a child grants no access to its
private outputs.

JSON includes only direct matches. `gwflow status Pair --json` returns Pair
alone with its own lifecycle progress. The quoted pattern above matches all
descendants, including nested children.

Use the Public job names and exact Submission names from the log index for
individual streams. A child's job name starts with `child_` and includes the
length of each local Task name to keep dots and underscores unambiguous. For
example, a target named `copy` in `Pair/Inner/Left` would have the Public job
name `child_4_Pair_5_Inner_4_Left__copy`. Top-level job names stay unchanged.

Use `gwflow run Pair --force` to refresh Pair and every descendant, or
`gwflow run Pair/Inner --force` to refresh just Inner and Left.
`gwflow run Pair/Inner/Left --force` forces Left alone. Add `--dry-run` to
preview the full scope and proposed result removals. Only ordinary producers
own results, so the shared directory prefix stays in place.

Use [`gwflow wait Pair`](#waiting-for-completion) to follow the selected
attempts through Completion. Use [`gwflow clean Pair`](#cleanup) to preview
the subtree's work and child-owned files.
The `logs`, `cancel` and `recover` commands also recognize qualified children.

Each registration takes the same optional `alias`, `key` and relative
`result_dir`. Names must be unique among siblings. Each `result_dir` adds a
prefix, defaulting to the local Task name. Only ordinary Tasks claim result
directories. The single destination for `pair.outputs["report"]` here is
`results/reports/Inner/source/copy.txt`.

Declare incoming data at each boundary, including the ordinary Task and
its consuming targets. Image dependencies stay implicit and Logical inputs
belong to their declaring ordinary Task. A composite can expose only a named
output of an immediate child. Use the enclosing Task's public handle when
passing an output to a sibling. Saved child handles and paths into managed
storage cannot cross that boundary.

### Reading an exposed output

Pass the public name to an ordinary Task as you would any Retained output.
For example, add this reader to the Workflow above.

```python
@task_template
def Outside(report):
    task = Task(inputs=[report])
    count = task.target("count", inputs=task.inputs, outputs=["lines.txt"])
    count << shell("wc -l < {report} > lines.txt", report=report)
    task.retain("lines", source=count.output("lines.txt"), path="lines.txt")
    return task

gwf.task(Outside(pair.outputs["report"]))
```

`gwflow run Outside` includes Pair and its prerequisites. Outside can queue
while Pair runs. Preparation waits for both Pair and Inner to finish
successfully, including required record compaction. If another required
child fails after Left installs the file, fix the failure and rerun the
same command. An existing file alone cannot release Outside.

Outside reads Left's single installed file. Exposing it creates no copy or
link. Left owns any Repair. Container input staging and result transfers
follow the usual rules. If Inner exposes a file only to a sibling inside
Pair, that sibling waits for Inner and can run before Pair finishes.

Adding Outside to a reusable Pair runs only Outside. Changing the public
binding or replacing any bound attempt requires a fresh Outside attempt
on its next selection, even if the file is unchanged. Recorded readers
protect the producer's full output set across public names, including
when the reader is omitted from the Workflow. Active or unresolved readers
block conflicting retries and replacement. During installation a queued
reader is safe only when its dependencies guarantee that it cannot start
until that exact installation succeeds.

### Packaging a text report

The [report-task package](../tests/fixtures/packaged_tasks/packages/report-task/src/report_task/pair.py)
defines Left, Right, Join, Pair and Outside with `@task_template`. In this
version of Pair, Left labels a line of text with a batch ID and writes a
separate index with the same ID. Join reads both files and Right's text.
Left and Join each keep diagnostics. The factory connects the children
through their output names.

```python
@task_template
def Pair(source, extra, *, index_first=False):
    task = CompositeTask(inputs=[source, extra])
    left = task.task(Left(source))
    right = task.task(Right(extra))
    join = task.task(Join(left.outputs["data"], left.outputs["index"], right.outputs["text"],
                          index_first=index_first))
    task.retain("report", source=join.outputs["summary"])
    return task
```

In the [single Pair workflow](../tests/fixtures/packaged_tasks/pair-workflow.py),
`pair.outputs["report"]` refers to `results/Pair/Join/summary.txt`. Join owns
that one file. There is no separate report directory, copy or link.
[Run this example](operating.md#run-the-packaged-pair-example) to see which
files cleanup can remove and when a changed reader needs them back.

The [batch workflow](../tests/fixtures/packaged_tasks/pair-batch.py) uses the
same Left factory three times. The standalone Left supplies one input shared
by both Pairs. Each Pair also registers its own Left. `Batch/Pair__A/Left`
and `Batch/Pair__B/Left` have independent attempts, even with identical
inputs. Only the two reports reach the Workflow through Batch. The
standalone Left's outputs also remain public.

### Logical inputs

Use a logical input when a workflow supplies both an identity for a dataset
and a decoder for its physical files. Register the input on the Task, include
the returned handle in each consuming target's inputs, and bind that handle
to a `shell()` placeholder. The command receives a path to a JSON descriptor.

```python
@task_template
def assemble():
    task = Task(inputs=["decode.py"])
    document = task.logical_input(
        "document",
        identity={"source": "manual", "revision": 7},
        files={"heading": "heading.txt", "body": "body.txt"},
        metadata={"encoding": "utf-8"},
    )
    write = task.target("write", inputs=[document, "decode.py"], outputs=["manual.txt"])
    write << shell("python {decoder} {document} > manual.txt",
                   decoder="decode.py", document=document)
    task.retain("manual", source=write.output("manual.txt"), path="manual.txt")
    return task

gwf.task(assemble())
```

For this declaration, `decode.py` can read the two named files in order.

```python
import json
from pathlib import Path
import sys

document = json.loads(Path(sys.argv[1]).read_text())
for role in ("heading", "body"):
    part = Path(document["files"][role])
    sys.stdout.write(part.read_text(encoding=document["metadata"]["encoding"]))
```

Each logical input name must be unique within its Task and follow the local
target name syntax. `identity` and `metadata` accept JSON values expressed as
Python strings, booleans, integers, finite floats, `None`, lists, and dictionaries
with string keys. Object member order is immaterial. The JSON types and list
order are significant. `files` accepts a nonempty mapping from nonempty string
names to external file paths. Relative paths start at the workflow directory.
When the physical data is required, each member must resolve to a regular file
outside managed storage. Use ordinary retained-output handles for data
produced by another Task.

The descriptor contains `name`, `identity`, `metadata`, and `files`. A host
target receives the absolute paths that preparation resolved. A container
target receives absolute paths to staged files inside the container. Read each
path by its key in `files`. Use the bound descriptor path every time a target
runs. Work cleanup can remove the descriptor and its staged files.

For a container target, the descriptor appears as `<logical input name>.json`
in its private work directory. To change that path, set
`stage_as={"inputs/document.json": document}` on the target. Its other staged
inputs and outputs must have distinct paths, including their parent directories
when a parent would also be a file. Each descriptor has private member paths
assigned in file-key order. Two members can therefore share a source basename.
Use the descriptor to find them even if their keys contain spaces or slashes.

gwflow trusts the author's declaration that equal logical identities represent
equivalent decoded data. Include values that change the computation in the
logical identity, command, or another tracked declaration. Use representation
metadata for information that the decoder needs, such as the file encoding.
Keep the consuming targets, their outputs, and their command templates stable
across representations. Decode each representation into the same internal
intermediates. Generated member paths do not enter the Task declaration.
The [bioinformatics example](../example/README.md#archive-one-sample-with-spring)
uses this pattern to switch from paired FASTQs to a SPRING archive.

Each attempt freezes its logical input names, identities, file selections,
and representation metadata. Preparation accepts the resolved paths, sizes,
and modification times into the Input baseline. Workers check this baseline
before computation, before accepting a consuming target's outputs, and before
installing the initial retained results. During these steps, a missing file
blocks progress and a changed observation invalidates the baseline. Retry with
unchanged inputs can keep checked computation. Changing the representation
before initial Completion requires a fresh attempt.

After successful Completion, gwflow can reuse the same attempt even after
work cleanup. For example, a workflow can remove two source files or select
an archive with the same logical identity even while the archive is offline. Reuse
checks the logical input names and identities, ordinary inputs, targets,
commands, images, producer attempts, and retained outputs. Inspection leaves
the attempt's descriptors and evidence intact. A file also declared as an
ordinary input must still be available.

If retained outputs are missing or damaged, Repair can restore them from
checked work under the same completed attempt while the logical sources are
offline. Consumers with an existing Input baseline defer until a later
invocation can check the restored results. A new direct consumer can queue
behind the producer's Repair. If cleanup or damage has made Repair impossible,
fresh computation requires the current physical representation before gwflow
removes previous results or submits replacement work.

An interruption during the initial copy or after the staging manifest is
written still requires the frozen physical inputs. Once the owned result
directory has been installed and its complete file set matches the checked
manifest, gwflow can finish recording Completion with the logical sources
offline. A damaged installed set loses that proof. An interrupted Repair can
resume from its recorded intent and matching checked work or result set.
Record compaction can also resume from valid Completion evidence.

If the identity changes, gwflow requires a fresh attempt. To recompute with
an equivalent representation, run `gwflow run TASK --force`. Force and
tracked computation changes also require available source files. Preparation
records a new physical Input baseline. The decoder then receives a descriptor
for the selected files.

## Commands and reports

### Executable, discovery, and backends

Use `gwflow` for `gwflow.Workflow` declarations and `gwf` for ordinary
`gwf.Workflow` declarations. The managed commands are `run`, `status`, `logs`,
`wait`, `cancel`, `recover`, `clean`, `config`, and `workers`.
Ordinary `gwf` workflow commands reject managed workflows before submitting work
or modifying managed evidence.

The default workflow is `workflow.py` with an object named `gwf`. Relative file
lookup searches the current directory and its parents. Select another file or
object with a global option, for example:

```sh
gwflow --file pipelines/workflow.py:pipeline --backend local status
gwflow config set backend local
gwflow workers -n 2 --max-memory 4g
```

Local workers must run in the same configured environment as the frontend.
Start them with `gwflow workers` for the same resolved workflow directory.
For an alternate file, use the same global `--file` option for workers and commands.
Each resolved directory selects one local scheduler through its Unix socket.
Different directories select separate schedulers. Symlink aliases that resolve
to the same directory select the same scheduler.
The worker command no longer accepts TCP host or port options. Remove retired
`backend.local` configuration, including `backend.local.hostname` and
`backend.local.port`. Any remaining setting in that namespace is rejected.

Before upgrading gwflow, stop old jobs. Restart the workers in the new environment
before submitting new work. Ordinary `gwf workers` and
older gwflow workers cannot confirm that canceled computation and its children
have stopped or verify the identity of a cancellation request. Inspection remains
available, but new managed submissions and cancellation require updated workers.
Stop old computation independently before replacing unsupported workers.
An unsafe terminal observation blocks
retry, attempt replacement, and cleanup until inactivity is established.

Managed local backend connections make at most three attempts. Each Unix-socket
connection uses a one-second socket timeout, with a 0.25-second pause between attempts.
If workers remain unreachable, commands that need them fail with guidance to
inspect `gwflow workers` for the reported workflow directory and socket.
A connection failure does not establish job inactivity or authorize retry,
replacement, or cleanup.
Task log indexes and `recover` retain their existing disk-evidence behavior.
`wait` reports the outage and keeps polling at its configured interval; its
overall `--timeout` still includes connection attempts and inspections. Without
that option, waiting through an outage has no overall time limit. These connection
limits do not impose a runtime limit on submitted jobs.

For Slurm, use the site's configured backend and shared storage; no local worker
process is needed. `--backend` overrides configuration and backend autodetection.
The existing `.gwfconf.json`, `.gwf/`, and backend plugin discovery conventions
remain in use. Global verbosity and color options precede the command.

Run all frontend commands for a workflow on one physical frontend. A guard
serializes submission and inspection through backend tracking persistence.
Slurm workers for the same Task may run on different machines even when
advisory locks are local to each machine. See [Storage](#storage) for the
shared bookkeeping requirements.
Submission returns before computation finishes; repeat status until the Tasks
are reusable before depending on their final results or cleaning their work.

### Local resources and walltime

`gwflow workers -n 2 --max-memory 4g` starts one scheduler with budgets of two
cores and 4 GiB of memory. `-n` is an alias for `--max-cores` and `-m` for
`--max-memory`. Without these options, the defaults are the process's available
cores and the system's physical memory. Set explicit budgets when sharing a host.

The core budget counts each running job's requested cores. A two-core job uses
a two-core budget by itself. A job starts only when its dependencies are ready
and both resource budgets can cover its requests. Requests above either total
budget fail clearly instead of waiting indefinitely. Unspecified local requests
use one core and `1g` of memory for each job, including lifecycle jobs.

Each workflow directory has independent budgets. Divide the machine's capacity
between concurrent schedulers and leave capacity for other programs. Idle budget
in one scheduler does not become available to another. These reservations only
control scheduling. They do not limit actual CPU or memory use, set application
thread counts, or provide operating-system containment.

Local walltime is the time limit for a running job. Its default is one hour,
including preparation and completion jobs. Long input preparation, result copying,
and record compaction need explicit limits when one hour is insufficient.
Use `walltime="HH:MM:SS"` in the defaults or options that govern the job.
The effective option order is:

| Job | Defaults and overrides, from lowest to highest priority |
| --- | --- |
| Computation | `Workflow(defaults=...)`, `Task(defaults=...)`, `task.target(..., walltime=...)` |
| Preparation | `Workflow(defaults=...)`, `Workflow(preparation_defaults=...)` |
| Completion | `Workflow(defaults=...)`, `Workflow(completion_defaults=...)` |

The same order applies to `cores` and `memory`. Task computation defaults and
target options do not change lifecycle jobs. For example, these Workflow defaults
give computation two hours, preparation three hours, and completion four hours:

```python
gwf = Workflow(
    defaults={"cores": 1, "memory": "1g", "walltime": "02:00:00"},
    preparation_defaults={"walltime": "03:00:00"},
    completion_defaults={"walltime": "04:00:00"},
)
```

A Task's `defaults={"walltime": "05:00:00"}` overrides the computation limit.
A target's `walltime="06:00:00"` overrides that Task default for its own job.
An effective `walltime=None` uses the one-hour local default, not an unlimited
runtime. The separate `gwflow wait --timeout` limits observation and leaves jobs
running when it expires.

If the operating system rejects a supervisor launch before the job starts, the
local worker records the failed Submission and releases its cores and memory.
Inspect the failure with `gwflow status TASK --details`. After the cause clears,
retry with `gwflow run TASK`.

On local walltime expiry, managed workers stop the job and its descendants before
recording confirmed termination and releasing its reservations. Unexpected
supervisor loss or missing termination evidence remains unresolved. It cannot
authorize retry, replacement, or cleanup. Use `gwflow workers` for these guarantees.
The official gwf package remains unmodified. The design is recorded in
[ADR 0020](adr/0020-adopt-gwf-3-local-schedulers-per-workflow.md).

### Task selection and execution scope

`run`, `status`, and `clean` accept multiple exact Task names and case-sensitive
Task-name globs. Quote patterns to prevent shell expansion:

```sh
gwflow run sample_a sample_b --dry-run
gwflow run 'mapping__[AB]'
gwflow status 'mapping__*' --status failed
```

Each selector must match at least one Task. All unmatched selectors are reported,
and the entire request fails even when other selectors match. Overlapping
selectors include a Task only once. Factory groups and public job names do not
expand to Tasks; a name that is itself a declared Task name still selects it.
Run and status select from current declarations. Cleanup also selects recorded
Task names whose declarations have been removed.

No selectors means all Tasks. A selected run's Execution scope includes those
Tasks and their required upstream dependencies, but does not add downstream
consumers. In A → B → C, `gwflow run C --dry-run` shows A, B, and C;
`gwflow status C` displays C and explains relevant upstream blockers.
`gwflow clean C` inspects C's work without adding A or B.

`gwflow run C --force` requests a fresh attempt for C alone. Added dependencies
undergo normal lifecycle and Reuse checks. `gwflow run --force` selects every
declared Task. To force a producer and then continue the broader workflow, run
those as separate invocations after the producer's work settles.

The complete workflow's declarations must be valid, including dependencies and
results layout. Runtime planning and image acquisition concern only the selected
Tasks and required upstream Tasks. Unrelated runtime failures do not block a
selected run. Shared-storage ownership and active or uncertain consumer
protections still apply outside the scope, including recorded consumers removed
from current declarations.

### JSON status

`gwflow status --json` prints one JSON document, including in a terminal.
It uses the same selector syntax, repeated `--status` filters, inspection rules
and scoped image acquisition as text status. JSON returns only direct matches.
For example, `gwflow status Pair --json` returns Pair alone. Use
`gwflow status Pair 'Pair/*' --json` for Pair and all descendants.
Each record counts only that Task's own jobs. JSON does not open the browser.
The `cancelled` filter alias selects `canceled` Tasks. A valid selection with no
matching states succeeds with an empty `tasks` array.

Combining JSON with `--plain`, `--static`, `--tree` or `--grouped` is a usage
error. Workflow prints, child-process output, and diagnostics go to stderr.
Stdout contains only the JSON document. Inspection preserves Task attempts and
retained work. Missing images can still be acquired under ordinary cache rules.

```sh
gwflow status 'mapping__*' --json > status.json
gwflow status --json --status failed --status blocked
gwflow status report --json --details
```

A successful report has integer `schema_version: 1`, a flat `tasks` array, and a
`notices` array. Both arrays are present, even when empty. It has no `error`.
Whole-workflow, exact-name, and pattern selections use the same Task layout.

| Task field | Type and meaning |
| --- | --- |
| `name` | String Task name accepted by selectors. |
| `attempt_id` | String recorded Task attempt ID, or null if unavailable. |
| `state` | String primary Task state. |
| `next_action` | String planned treatment within the inspected Execution scope. |
| `progress` | Object with integer-or-null `completed` and integer `total`. |
| `reason` | Object with string `code` and readable string `message`. |
| `jobs` | Array of job records, present only with `--details`. |

Summary reports omit `jobs`. Requested unavailable values use null. Null differs
from an omitted, unrequested section. The recorded attempt ID remains visible
when fresh work is planned. Inspection allocates no replacement identity.
Retry, Repair, and resumed initialization retain the recorded identity.

With `--details`, every Task has a `jobs` array. Each job has all six fields:

| Job field | Type and meaning |
| --- | --- |
| `name` | String Public job name, stable across attempts and retries. |
| `submission_name` | String name of the recorded submission, or null if unavailable. |
| `backend_id` | String job ID in Slurm or another execution backend, or null if unavailable. Numeric IDs become strings. |
| `state` | String current job state, after ordinary repetition rules. |
| `observed_state` | String assessed outcome of the recorded submission before repetition rules, or null if unavailable. |
| `in_current_definition` | Boolean that is true for current computation and lifecycle jobs, and false for surviving removed jobs. |

Job states are `pending`, `queued`, `running`, `completed`, `failed`, `canceled`,
and `unknown`. An observed state combines scheduler information with checked
execution evidence. It is not a raw scheduler state. Checked evidence can
establish completion even when the scheduler reports UNKNOWN.
Null means that no recorded submission or observation is available.
`unknown` means that inspection could not resolve a submission's outcome.

For example, an earlier successful job that must repeat can appear as:

```json
{
  "name": "report__compute",
  "submission_name": "report__compute__0123456789abcdef0123456789abcdef__abcdef0123456789abcdef0123456789",
  "backend_id": "12345",
  "state": "pending",
  "observed_state": "completed",
  "in_current_definition": true
}
```

The identifiers in this example are illustrative. The recorded identifiers
still refer to the earlier submission. Inspection allocates no future retry
identifiers. A retry creates a new Submission name while retaining the Public
job name. Use the Submission name to select its exact logs. Its presence alone
does not establish that the scheduler accepted the job.
Equal `state` and `observed_state` values do not prove that repetition is
unnecessary. For example, a failed job can need a retry while both fields remain
`failed`.

The array also includes removed jobs from the currently recorded attempt while
they remain queued, running, or unresolved. Their states describe the surviving
submissions without repetition rules from the new definition. Removed jobs do
not count toward current progress. Once their outcome is known to be inactive,
they disappear from the array. The array does not enumerate earlier attempts
or every historical submission.

JSON progress counts only the Task's own current computation targets and
Lifecycle jobs, with or without `--details`. A single-target Task has a JSON
total of three. A Composite Task has a JSON total of two.
It excludes removed jobs and work that must repeat. Unknown completion counts
use null. Full counts can accompany blocked or deferred Tasks and do not prove
Reuse. A Next action describes a plan. Scope blockers and later reassessment can
still prevent submission.

Task states are `pending`, `queued`, `preparing`, `running`, `finishing`,
`reusable`, `repairable`, `deferred`, `failed`, `canceled`, and `blocked`.
They follow the ordinary [status and progress rules](#status-views-and-progress).
Next actions and their reason codes are:

| Next action | Reason code | Meaning |
| --- | --- | --- |
| `run` | `no_attempt` | No recorded attempt exists. |
| `run` | `definition_requires_refresh` | Structure, commands, or command evidence require a fresh attempt. |
| `run` | `inputs_changed` | Tracked external-input properties changed. |
| `run` | `upstream_attempt_changed` | An upstream attempt changed or will be replaced. |
| `run` | `prior_work_unusable` | Existing work cannot restore valid results. |
| `run` | `initialization_incomplete` | Resume initialization with its selected attempt ID. |
| `continue` | `submissions_pending` | Submit remaining jobs without repeating admitted work. |
| `retry` | `jobs_require_retry` | Repeat failed, canceled, or invalid jobs, including interrupted preparation. |
| `finish` | `completion_pending` | Finish installation, recovery, or record compaction. |
| `repair` | `results_need_repair` | Restore retained results from valid work. |
| `reuse` | `results_valid` | Completion evidence and retained results satisfy Reuse checks. |
| `wait` | `jobs_active` | Existing jobs are queued or running. |
| `defer` | `upstream_recovery_pending` | Reassess inputs after upstream result recovery. |
| `blocked` | `image_unavailable` | A required image cannot be acquired or checked. |
| `blocked` | `input_unavailable` | A required input is missing or cannot be checked. |
| `blocked` | `submission_unresolved` | A submission identity or outcome cannot be established. |
| `blocked` | `activity_conflict` | Known queued or running work prevents the change. |
| `blocked` | `validation_failed` | Another validation problem prevents proceeding. |

Each notice has string `code`, string `message`, and a `task_names` array of
strings. Notices cover selected Tasks and required upstream Tasks. Filters do
not hide notices, and unrelated blockers stay outside the inspected scope.
A Task can appear in more than one notice.

| Notice code | Meaning |
| --- | --- |
| `workflow_blocked` | Named blocking Tasks prevent new submissions within the scope. |
| `upstream_recovery_pending` | Named Tasks need a later invocation after upstream recovery. |
| `completion_followup_required` | Retrying Tasks need another invocation after their previous queued completion job settles. |
| `submission_investigation_required` | Current recorded submissions have unresolved outcomes. |

Ordinary completion activity does not create a retry follow-up notice. An
investigation notice does not establish that recovery is safe or necessary.
Before `gwflow recover`, establish whole-Task inactivity, including computation,
preparation, and completion jobs. Cancellation requests alone do not establish
inactivity.

Successful inspection returns exit code 0, including reports of blocked or
failed Tasks. Failed inspection returns an error document without partial Task
rows or notices:

```json
{"schema_version": 1, "error": {"code": "usage_error", "message": "No Tasks match: missing"}}
```

`usage_error` returns exit code 2 for invalid status arguments or options,
including parser failures. `inspection_failed` returns exit code 1 for caught
workflow-loading or inspection failures. Both include a readable string message.
This error boundary does not cover every malformed global invocation. Existing
explicit exits and interruption behavior remain in effect.

The schema version is independent of the gwflow version. Readers must ignore
unfamiliar fields. New state, action, reason, notice, and error codes are
compatible additions. Preserve unfamiliar values and readable messages. Treat
unfamiliar states conservatively without inferring success, failure, or
inactivity. Use generic fallbacks for unfamiliar reasons and notices. Treat
unfamiliar error codes as inspection failures.

Existing fields and code meanings remain stable within a schema version.
Removing or renaming fields or values, or changing their types or meanings,
requires a new schema version. During stable 1.x, a breaking change to the
public status JSON interface also requires a new major gwflow release.
Pre-1.0 releases follow the [pre-1.0 compatibility policy](#compatibility).

### Status views and progress

`status` opens an interactive browser when stdout supports terminal decoration,
keyboard input is available, and the terminal is at least 40 columns by 12 rows.
The browser uses full color, including when `NO_COLOR` is set. `status --static`
prints one formatted report with progress bars and numeric fractions. `--plain`
prints an undecorated report and wins if both options are supplied. Redirected
or piped text output is always plain. Unavailable keyboard input selects a formatted
static report; unsupported terminals and encodings select plain output. A
terminal too small for automatic browser entry gets a brief stderr explanation
and a plain static report.

If the workflow declares a Composite Task, human-readable status uses a
**tree by default**, even when the selection contains only ordinary Tasks.
This applies to the browser and to formatted, plain and redirected reports.
Use `--tree` or `--grouped` to choose a view explicitly.

| Request | Workflow with a Composite Task | Ordinary-only workflow |
| --- | --- | --- |
| `gwflow status` or a filter-only request | Task tree | Grouped overview |
| `gwflow status '*'` or any explicit Task selectors | Tree revealing direct matches | Flat selected Task rows |
| `gwflow status --details` with or without selectors | Expanded tree with jobs | Selected Tasks expanded with their jobs |

The browser starts with top-level Tasks collapsed and opens the paths to
explicit matches. For example, `gwflow status Pair/Inner` includes Inner's
descendants, shows Pair as context and focuses the collapsed Inner.
Right reveals its children. The tree uses local names. Enter opens details
with the full Qualified Task name. Context ancestors contribute no jobs or
selected Tasks. Siblings appear in dependency order, with declaration order
breaking ties.

In the [fruit workflow](../tests/fixtures/fruit.py), Market contains Baskets
and Count. Baskets contains A and B. Use Right on Market, then move to Baskets
and press Right to see A and B. Once A finishes, Baskets shows `1/2` and
Market shows `1/3`. Running Market reuses A, runs the remaining ten jobs and
brings those totals to `2/2` and `3/3`. Press `r` to see the new observations.

```sh
gwflow status Market              # browse the whole subtree
gwflow status Market/Baskets/A    # show A with both ancestors as context
gwflow status Market --grouped    # compare groups within Market
gwflow status Market --plain      # print every selected level
gwflow status Market --json       # report only Market and its own progress
```

The tree groups two or more selected siblings with the same Task implementation
and effective name prefix. This includes repeated Composite Tasks. For example,
`Baskets__west` and `Baskets__east` share a `[group] Baskets` branch. Each
can have its own `[group] Sort` branch. A single selected instance appears
directly. Enter or Space toggles a group. Enter on a Task opens its details.

Each group shows reusable instances and completed targets across the members'
subtrees. If one of two Baskets instances is reusable and the other has yet
to start, the group shows `1/2 reusable` and `2/4` targets. Filtering keeps the
selected membership and totals. If a reader must appear between two instances,
the tree shows the conflicting instances directly to keep producers before
readers. For example, `Sort__A` can feed `Check`, which feeds `Sort__B`.

In the tree, `/` searches Qualified Task names and `f` edits the state filter.
Both open the paths to matching Tasks, keep their ancestors as context and
hide unrelated branches. For example, searching for `/Inner/Left` reveals
Left beneath Pair and Inner. Clear the search and state filter to restore
the previous expansion and position. Press `r` to refresh while keeping
the filters, expanded branches, highlighted row and scroll position where
possible.

Collapsed branches count failed, blocked and canceled descendants across
the selection before filtering. If A fails, its enclosing Baskets and Market
can both show the failed state. Market counts one failure for A and one
blockage for Count if Count depends on A. An independent failure of Baskets'
own Completion counts separately.

Press `p` to reveal the paths to originating problems and focus the first.
Press it again to cycle through them in tree order. Navigation stays within
the current selection and filters. To reveal hidden problems, submit an empty
search with `/` or clear state filters with `f`, `c`, Enter. To inspect an
origin outside the selection, include its Qualified Task name when starting
status.

In tree view, `--details` opens all branches with preparation before children and
Completion after them. Ordinary computation jobs appear between their own
preparation and completion jobs. Collapsing a branch hides its descendants
and keeps its own jobs visible. Static trees always expand every selected
branch and use Qualified Task names. Use `--static` for one formatted
report, or `--plain` or redirection for an undecorated report with
ASCII connectors.

Use `g` or `--grouped` to compare instances across parents within the selection,
for example `gwflow status 'Pair/*' --grouped`. This overview combines even
instances separated in the tree by dependencies. It shows reusable instances
and completed targets, counting each target once per group even when a member is
nested inside another member. `--grouped --details` opens flat Task rows with
expanded jobs. Choose at most one of `--tree` and `--grouped`. Both are
incompatible with `--json`.

In the grouped overview, Enter opens the selected group's members on a
full-width screen. In the tree, Enter expands or collapses a sibling group
in place. In both views, Enter on a Task or job opens its details.
Breadcrumbs show the current location. Task details lead with state,
Targets completed, Next action, and the concrete reason, followed by the Jobs table.
Task details omit the former attempt, paths, and diagnostics panel.
Job details retain the captured
submission state and identity even when that work must repeat for Task progress.
Job identifiers and log paths occupy one line with aligned bold labels. Long
values are shortened in the middle without expandable or horizontally scrolling
fields. The Logs panel is a two-column **Kind / Path** table, with `stdout` and
`stderr` rows, a shaded header, and an unshaded separator. Up/Down or j/k selects
a stream regardless of pathname length; Enter or a click opens that log directly.
Tab and Shift+Tab also switch between streams.
Esc returns to the selected stream. Opening a log reads its saved contents without
inspecting the workflow again.
In Job details, `l` is disabled. History is in the parent Task view; there is no `h` shortcut.
Individual jobs have states, without computation percentages. The Jobs table
uses enough space for its rows, with a scroll limit to leave room for History; Task details omit command suggestions and copy buttons.
The browser executes no
run, cancellation, cleanup, or recovery commands.

The one-line footer separates key–action pairs with `│`. Keys are bold cyan;
labels remain plain. Actions depend on the current view, with Back, Help, and
Quit at the end where applicable. Narrow terminals keep the essential actions
and omit whole lower-priority pairs; `?` opens the complete keyboard reference.
Search shows Apply and Cancel because shortcut letters are entered as text.

| Key | Action |
| --- | --- |
| Up / Down or `j` / `k` | Select a row or scroll details |
| Right / Left in the Task tree | Expand or move to the first child Task / collapse or move to the parent |
| Space in the Task tree | Toggle the highlighted branch |
| `e` / `c` in the Task tree | Expand / collapse all branches without changing job visibility |
| `p` in the Task tree | Reveal and cycle through originating problems |
| Enter | Open the selected row or activate a control |
| Esc | Return with focus and scroll position preserved; stay at the root |
| Tab / Shift+Tab | Move between controls and expandable sections |
| Home / End, Page Up / Page Down | Navigate longer lists and detail panes |
| `g` | Return to groups within the original Task selection |
| `/` | Edit a literal, case-insensitive Task-name search; Enter applies, Esc cancels |
| `f` | Edit primary Task states; Space toggles, Enter applies, Esc cancels, `c` clears choices |
| `r` | Inspect again using the original workflow, backend, and Task selectors |
| `l` | Choose stdout/stderr for the selected job or historical submission; Job details use Up/Down or j/k and Enter instead |
| `u` | Reload the current log/history without inspecting status |
| `F` | Toggle following of the selected log; initially off |
| `w` | Toggle log wrapping; initially off. Left/Right scroll unwrapped lines |
| `?` | Show the keyboard reference and captured inspection diagnostics |
| `q` | Quit status |
| Ctrl+C | Interrupt using ordinary CLI behavior |

The browser captures one inspection in a separate, stoppable process. Loading
shows the current phase and elapsed time. Workflow stdout and diagnostics are
captured for inspection from help. The frontend lock is released after capture;
navigation and filters never import the workflow again or query the scheduler.
Only `r` starts another inspection; repeated requests while busy are ignored.
There is no timed refresh. A refresh imports current definitions in a fresh
process and reapplies every original selector. Newly matching Tasks can enter;
any now-unmatched selector makes refresh fail. The old snapshot stays browsable
while inspection runs. Success replaces the observations together, preserving
the current view, filters, stable item focus, and scroll where possible. If an
item disappears, status returns to the nearest surviving parent and explains why.
Open log and historical Job views remain pinned, with a notice when their Task leaves
the refreshed selection or current work changes. Esc then finds the nearest
surviving parent. A now-unmatched original selector still makes refresh fail.

The Task view includes a **History** panel below Jobs. Opening the Task starts a
background read of its saved records without inspecting the workflow or querying
the scheduler. Jobs shows current observations; History shows earlier retries
within the current attempt and previous attempts, grouped by attempt. Current
recorded submissions are omitted from History to avoid repeating Jobs. Empty
previous attempts remain visible, including after work cleanup; a Task with no
earlier records shows “No earlier submissions.”

History uses a compact table with one line per submission: Job, Recorded state,
History (Earlier submission or Previous attempt), Attempt, and Submission. State
symbols and colors follow the other status views; history categories use cyan and
magenta. Long identifiers stay on one line. Left/Right scrolls horizontally;
Home/End goes to the left/right edge. The column headings remain visible while
scrolling vertically, with a thin separator underneath. History has no read-timestamp line.
All table headings use the same shaded background. History's Job column aligns
with its panel title and the Jobs table's Name column.

Tab moves between Jobs and History. Each panel scrolls independently.
Use Up/Down or j/k to select an entry and Enter to open its Job and Logs panels.
For Tasks in a composition, Tab also reaches the detail pane. Press Home
there to see the branch's target counts, then use Up/Down or j/k to scroll.
Historical submissions use the same layout and stream controls as current jobs:
Up/Down, j/k, or Tab selects stdout/stderr and Enter opens the log. Historical
details show the recorded state and remain tied to the selected submission across
status refreshes. `l` on a History row also opens these panels; inside Job details
it is disabled. Esc from a log restores its selected stream; another Esc returns
to the selected History row.
Both current and historical Job panels include Attempt below Backend job.
History states are recorded evidence, not fresh scheduler observations. `u`
reloads history without refreshing status; `r` refreshes the Task and Jobs while
preserving the history already read. Leaving the Task stops any pending history
read. If a refresh removes the Task, normal parent navigation applies; an open
historical Job view or log remains pinned to its exact submission.

Logs initially show up to the latest 200 newline-delimited lines. A 64 KiB byte
window can contain fewer lines or only part of one exceptionally long line;
the read notice identifies that limit. Page Up/Down scroll within the portion
and read the adjacent portion at its edge. Home/End jump directly to the
beginning/latest, without scanning the file for a total line count. Logs open
without wrapping; Left/Right scroll horizontally. Press `w` to toggle wrapping;
the log panel border shows the current setting. When wrapping is enabled, lines
longer than 2,048 characters are segmented with continuation markers.
Paging preserves UTF-8 character boundaries and keeps every portion accessible.

Each log read has its own timestamp. The previous read details remain visible while
the next read is pending, keeping live updates from shifting the panels.
`u` preserves the log's reading position where
possible, or loads the latest output when already at the end. It reloads saved
history without changing the status snapshot or its age. `r` leaves independently
read text, history, and their positions intact. Following starts off. A missing or
unreadable stream shows its failure and preserves any previously read portion.
For a missing file, the viewer says “No stdout/stderr log available” and explains
that the submission may not have started or its log may have been removed.
Attempt and Path remain visible, without a raw file-not-found error or permissions
advice. Missing logs do not change the recorded job state.
While following is off, detected replacement, truncation, or changes to the previous portion preserve
the displayed text and offer `u`; paging never joins old and replacement content.
The `Log information` panel shows **Read at:** with a timestamp, followed by
**Attempt:** and **Path:**. A green `(live)` appears beside the timestamp only
while following; manual mode has no indicator. Task and Public job names remain
in the breadcrumb. The path identifies the submission, so there is no separate
Submission field or Details section. Long identifiers and paths stay on one line.
Partial reads show a short notice such as “Showing latest 200 lines”; complete
and empty files omit this notice. Errors and file-change notices remain visible.
The selected stream opens automatically in its own panel below, which uses
the remaining space and receives initial keyboard focus. Empty files show
`Log is empty.` Tab switches to the information panel, where arrows or j/k scroll
complete notices and errors even at 40 × 12. Read failures do not change the
latest inspection's exit result.

Uppercase `F` toggles between manual mode and live following of the selected
exact-submission path. Live mode checks about once per second and keeps the
latest bounded portion at the end. The live indicator is independent of the status snapshot's
age. Up, `k`, Page Up, Home, upward mouse-wheel scrolling, and upward scrollbar
movement switch to manual mode; `F` enables live mode again. End jumps to latest
without enabling following. `u` while following also reads the latest portion. Leaving the log,
including opening Help, filters, or a terminal-size overlay, switches to manual mode
and stops its pending read and retries. Returning leaves it in manual mode.

Following reloads the latest portion after detected replacement, truncation, or
rewriting, and retains a visible change notice. If output advances beyond the
previous portion, a notice directs readers to Home/Page Up for earlier content.
Missing or unreadable files preserve the displayed text, marked as previously
read; retries continue only while following is enabled. A visible recovery notice
appears when the path becomes readable. `r` preserves following and the exact
selected submission, even when current work changes or the Task disappears.
Following and recovery never import the workflow or query the scheduler.

The reader uses at most 128 KiB + 16 bytes of log I/O per request, including
the previous-window consistency check and a few bytes of UTF-8 context. A raw
window is at most 64 KiB + 6 bytes. The decoded and rendered representations
each retain at most 196 KiB of log text, including visible replacements and
continuation markers; these bounds exclude widget/style metadata and layout
caches. Only one read per view is in flight. A separate, stoppable process owns
blocking file I/O and releases its files on completion or when the view closes.
The same read and retained-text bounds apply during following and recovery;
each successful read replaces the previous portion rather than accumulating it.
Ordinary ANSI colors and emphasis survive; cursor movement, screen clearing,
and other terminal controls are omitted or shown visibly. Undecodable UTF-8
bytes appear as `�` with a notice. Saved files and standalone raw-log commands
retain their original content.

Search and state filters narrow the captured selected Tasks; clearing both
restores the original selector scope. Search treats characters such as `*`
literally. While typing, shortcut letters enter text. State choices start from
`--status`; selecting no states shows all primary states. Scope, active filters,
and matching/selected counts remain visible. Groups retain their full selected
membership for progress and state counts, with a separate filter-match count.
For example, a 24-Task group with 14 reusable, four active, and six failed Tasks
still shows 14/24 and those counts when the failed filter exposes six matches.
Required workflow notices remain visible when their affected Tasks are hidden.

Inside a Task group, the panel title identifies the group. For groups of
top-level Tasks the `Instance` column shows each Task's Instance key, or
`(no key)` when none was supplied. Groups containing children show qualified
names so the same local name under two parents stays distinguishable.
Lists spanning groups retain full Task names. Search still matches full Task
names, and details retain them. Job summaries and workspace notes share the
Task's row in a `Details` column when space permits; longer summaries and narrow
terminals place them underneath.

Snapshot age measures time since the last successful inspection. A failed
refresh retains those observations and their age, with a visible error; Tab
focuses the error banner and Enter opens complete error details. A later
successful refresh clears the failure. An initial operational failure shows
its concrete error and expandable complete traceback for unexpected failures;
no snapshot is shown as successful; `r` retries. Observed blocked Tasks are a valid snapshot.

Quitting stops an unfinished inspection and its owned subprocesses, releases
inspection resources, and restores the terminal. Already submitted workflow
jobs continue. Exit status follows the latest completed inspection: zero for
success, one for failure or before any completion. Quitting during refresh uses
the previous completed result. Final inspection errors remain on stderr. Unexpected UI
failures restore the terminal and report the full exception chain on stderr.
Shrinking below 40 × 12 shows a resize notice; enlarging restores the current
view without another inspection. Long list names may use ellipses; full names
remain available in details.

Resolve Task selectors before `--status` filtering. A valid selection emptied by
the filter succeeds with an empty report (`No Tasks match the filter.` in the
grouped overview); an unmatched selector fails.
Filtering matches the primary Task state, so a blocked Task containing failed
jobs matches `blocked`, not `failed`.

The overview groups the same qualified factory implementation and effective
name prefix. A default use and an alias matching that default share a group;
other aliases remain separate. Names are not split to infer groups. A unique
prefix displays alone; shared prefixes display `prefix@module.qualified_factory`.
These are display labels, not selectors, and are determined before filtering.
Grouped reports include `gwflow status '*' --static` to list Task names,
using the original selectors in place of `'*'` for a narrower selection.
An unmatched group label shows up to five actual member names and, only when
it selects exactly that group's members, a quoted Task-name pattern. A label
that is also a Task name matches the named Task. If it is a Composite Task,
human-readable status includes its descendants. JSON keeps just the match.
Groups rank by their earliest member in dependency order, with declaration-order
ties; filtering an early member does not reorder surviving groups.

The header reports selected Tasks against all declared Tasks. A group's Reusable
fraction counts reusable Tasks over its selected members. Overview summaries
combine preparing, running, and finishing as `active`; queued work stays separate.
State filters hide groups without matching Tasks, but each visible group's
fraction and state counts cover its complete selected membership before filtering.
The report identifies how many Tasks match separately. Filtering the group below
to failed Tasks therefore keeps `14/24`, `4 active`, and `6 failed`, and adds
`6 Tasks match the filter`.
For example:

```text
45 of 45 Tasks selected
33 reusable, 4 active, 6 failed, 2 queued

Group              Reusable  Other states
prepare_reference       1/1
duplex_mapping        14/24  4 active, 6 failed
mutect2_calling        18/20  2 queued
```

Task rows and expanded jobs follow stable dependency order. **Targets completed**
counts valid completed computation targets over the current total. Preparation
and completion appear in job details and do not contribute to the fraction.
A single-target Task starts at `0/1` and can show `finishing 1/1` or `failed 1/1`
after successful computation. Check the state to determine Reuse.

Fresh attempts start at zero. Retries keep valid completed targets and exclude
work that must repeat. Repair that only reopens completion keeps the full count.
Removed targets drop out. Reusable Tasks retain full counts after work cleanup.

Composite Task rows and details show **Subtree progress** across all levels of
children. Count each target once before search and state filters, even with
overlapping selectors or dependencies between siblings. Upstream Tasks outside
the branch contribute nothing. A nested branch at `2/3` and a child at `1/2`
give `3/5`. A branch without targets contributes zero and shows `—` without
a bar, or `-` in ASCII.

If a target count is unknown, its subtree and group keep the full denominator.
In the example above, an unknown child changes the parent to `?/5`. Formatted
views show a stationary hatched bar. Open Task details or use static `--details`
to see the Qualified Task name and reason, such as an unavailable image or an
unresolved submission. Plain reports omit the bars.

Interactive views, static reports, and submission progress share the same
heavy chevrons in standard green, gray light chevrons for the remaining
track, and yellow slashes for unknown counts. The terminal dim attribute is
disabled. Completed and remaining progress remain distinct when color is disabled.

During initial inspection and refresh, a spinner marks the scheduler wait.
Once its initial observations are available, `Inspecting Tasks: 37/120` counts
finished Task inspections within the inspection scope, including required
upstream Tasks and blocked Tasks. This is inspection progress, not completed
jobs or an estimate of remaining time. Dependency checks follow as a separate
phase. Plain and redirected output print phase messages without per-Task counts.

The primary states are pending, queued, preparing, running, finishing, reusable,
repairable, deferred, failed, canceled, and blocked. Blockage takes precedence
over failure, then cancellation, then ongoing work. Diagnostics still include
jobs running inside a failed, canceled, or blocked Task. Historical backend
failures of superseded submissions do not override current successful completion.
A known failure or cancellation of the selected completion submission requires
a completion retry, even when retained outputs are valid.

A Composite Task owns only its preparation and Completion jobs. Each child
reports its jobs in a separate row. A blocked, failed or canceled child can
determine the composite's state in that priority order.
The Next action and its reason code still describe the plan for the
composite itself. For example, before the first run a missing child image
can leave a Pair with three computation targets `blocked` at `?/3`.
In JSON, progress remains `0/2`, `next_action` remains `run` and `attempt_id`
remains null. The reason names the child and the workflow notice identifies
which Task prevents submission.

`--details` places each Task's preparation, computation, and completion jobs below
its row. Child rows show job names and states. In a static report, this does not
add attempt paths or full planner diagnostics; use
`gwflow run TASK --dry-run --details` for those. The interactive browser exposes
them in Task and job details. Both modes use captured observations; only an
explicit interactive refresh obtains newer observations.

### Attention, notices, and complete text

Grouped status previews up to five blocked, five failed, and five canceled Tasks
independently. Each category reports the full selected count and any omitted
count. Its job totals include observed failed, canceled, running, and queued jobs
across every category member, including omitted Tasks. Jobs removed from the
current declaration still count in activity diagnostics but not in the current
progress denominator. Incomplete observations never imply zero activity.

Each category prints a shell-quoted inspection command such as
`gwflow status '*' --status failed`. It retains relevant workflow, backend, global,
and presentation options, uses Task rows, and filters to that category. Flat and
detailed views show all selected Tasks without repeating the bounded preview.

Required actions appear in `Workflow notices`, even when a state filter leaves
no rows. Notices include all relevant blocked Tasks and reminders to run again
after upstream result recovery or after an obsolete completion job settles.
An upstream or state-filtered Task absent from the rows is marked
`(outside selection)`. These notices are uncapped within the assessed scope;
unrelated runtime blockers do not enter a selected status report. Active jobs
may continue even when no new work can be submitted. Routine work-directory
details do not create notices, and notices use the same observations as the rows.

Run and static status keep all text included in the chosen view complete,
wrapping or stacking it at narrow widths. Long static status identifiers and copyable attention
commands remain intact in the output stream and may wrap visually in the terminal.
`--details` controls diagnostic depth. `--plain` removes report colors and
decoration; `NO_COLOR=1` keeps formatted static layout, bars, and symbols without color.
Global `--no-color` and `--use-color` have been removed. The project `no_color`
setting is ignored, without rewriting configuration files.
Redirected reports and diagnostic logging are automatically undecorated.
Unsupported terminals use a plain fallback.

Inspection, scheduler waits, frontend-lock waits, and image acquisition show
their current phase and elapsed time on formatted terminals. Plain or redirected
commands write concise phase messages to stderr without animation or timer spam.
Cached images are reused without acquisition just to display activity.

Expected command errors include relevant source or resource information and
known next steps. Syntax errors identify the file and line. Unexpected failures
include their full exception chain and traceback from the same invocation;
neither `--details` nor `--verbose debug` is needed to obtain it. Partial-action
receipts remain on stdout and errors/logging on stderr. Inspection still succeeds
when it observes blocked or failed Tasks; operational failures exit with one and
usage errors with two. Raw individual log content is preserved.

### Plans, submission outcomes, and inspection

`gwflow run --dry-run` and `gwflow run` show the same intended
**Task / Next action / Why** plan. Actions are Run, Continue, Retry, Finish,
Repair, Reuse, Wait, Defer, or Blocked. A Task's current state is separate from
its Next action: a failed completion job can need Finish, and a failed consumer
can need Defer until upstream results recover.

The preview is labeled **Run preview — no jobs will be submitted** and gives
planned submission counts, for example `Would submit 9 jobs across 3 Tasks.`
An actual run starts with **Execution plan**. Both show the full Execution scope,
including required upstream Tasks. A blocked plan shows its blockers and omits
submission counts that could be mistaken for an executable plan.

Detailed run reports include the full reason, changed inputs and commands,
attempt UUIDs, work/results/staging paths, expected producer attempts, active
consumers, public job names, available backend IDs, log paths, and planned
submissions. Previous retained-result removal is disclosed, including Repair or
transfer recovery that replaces results. Dry-run uses conditional wording and
allocates no fresh attempt UUID. A blocker in the Execution scope prevents all
new submissions for that invocation. Blocked status succeeds as inspection;
blocked run and dry-run return an error.

Actual runs report only confirmed new backend acceptances, including lifecycle
jobs, for example `Submitted 9 jobs across 3 Tasks.` A Task counts when it receives
at least one new job; that does not mean it is fully submitted or finished.
Runs with no new submissions say so. Dry-run and blocked plans never claim
submission.

During formatted terminal submission, a bar shows confirmed new backend
acceptances over planned submissions, including preparation and completion
jobs. For example, `3/9 confirmed` counts acceptances, not finished computation.
Unconfirmed acceptance never advances the bar. Plain, redirected, and unsupported
terminal output retain the plan and outcome without animation. `NO_COLOR` keeps
the bar while omitting its colors.

Interrupted submission separately lists confirmed jobs, unconfirmed acceptance, and planned
jobs not attempted. An exception after entering a backend can happen after
acceptance; it proves neither rejection nor execution failure. Already submitted
jobs may continue, and submission is not rolled back. Failed or uncertain jobs
keep available full attempt, submission, and backend identifiers in the default
receipt, including failures after confirmed acceptance. `--details` includes all
individual outcomes; routine per-job backend announcements are available through
`--verbose debug`. Reports go to stdout; operational diagnostics and command errors
go to stderr. These receipts come from the same invocation; do not repeat a run
to obtain diagnostics for an earlier submission.

Status, dry-run, logs, cancellation, and cleanup preview wait for frontend bookkeeping transitions
and leave Task attempts, baselines, Completion records, work, and results intact.
Run, run preview, and status may acquire missing registry images for selected
and required upstream Tasks, including otherwise reusable Tasks. Cleanup neither
acquires nor deletes images. Observations are not a distributed snapshot: jobs
and files can change afterward, so run and cleanup recheck before acting.

### Waiting for completion

`gwflow wait` observes existing Task attempts without submitting, retrying, recovering,
or canceling work. Exact names and quoted patterns select Tasks and their required
upstream Tasks. No selectors means all declared Tasks. Downstream and unrelated
Tasks stay outside the selected scope.

For a composite, use the same selectors as `gwflow run`. For example,
`gwflow wait Pair` includes Pair, all its descendants and their prerequisites.
`gwflow wait Pair/Inner` limits the wait to that subtree and its prerequisites.
If Pair has a child named Join, `gwflow wait Pair/Join` observes Join and
its required producers, including any composite boundaries it depends on.
It can succeed while an unrelated sibling still runs. To observe all
descendants without requiring Pair itself to finish, use `gwflow wait 'Pair/*'`.

Waiting fixes the Task set and attempt identities at startup. Each inspection
loads the current workflow and inputs. A replaced attempt, removed Task, or tracked
change that invalidates the awaited work ends the wait. Newly declared Tasks do
not expand the scope. Changing the children or exposed outputs of an awaited
composite invalidates its attempt. Success requires Reuse and a successful
completion job, including record compaction, for every awaited attempt.

After operator recovery and a successful retry, waiting still checks the
scheduler that admitted the earlier Submission. If that exact job is active
again or its outcome remains unresolved, either frontend backend selection
keeps waiting. This also applies to a child's earlier Submission when
waiting for its parent. Once the job is terminal and all awaited attempts
are reusable, waiting returns success.

The first inspection starts immediately. Later inspections pause for 60 seconds.
Use `gwflow wait report --interval 5` to change the pause to five seconds. Waiting
has no time limit by default. Scheduler-query failures and unknown job outcomes keep waiting
until sufficient observations or checked execution evidence resolve them. Known
failures and invalidated attempts still end the wait promptly. Other loading or
inspection errors also end the wait.

Use `gwflow wait report --timeout 300` to limit the whole command to five minutes.
The limit starts at command startup. It includes configuration and workflow loading,
lock waits, scheduler queries, other inspection work, and pauses. Scheduler failures
and unknown job outcomes do not reset the limit. Pauses stop when the remaining
time expires. The timeout must be a finite number greater than zero.

In a terminal, waiting shows the initial inspection phase, then a compact table
with Task states and the same target counts as human-readable status. For
example, a queued parent with one reusable single-target child and 23 other
single-target children at zero shows `1/24`. The header counts complete Tasks.
A failed completion job still fails the wait even if every target succeeded.
The display stays still between inspections
and updates when the phase, state, progress counts or visible details change.
Redirected output reports state changes and a final result. Routine inspection
phases and internal submission names stay hidden. Failures, required actions,
scheduler problems, and recovery retain their explanations.
Unchanged inspections stay silent. All messages, including output from workflow
loading, go to stderr. Stdout stays empty. Use `gwflow wait report 2>wait.log` to
capture the messages. Exit codes are `0` for completion, `1` for failed work or
another waiting error, `2` for invalid command usage, `124` for timeout, and `130`
for Ctrl+C.

If completion needs another command, waiting returns `1`. This includes Tasks
without attempts, deferred work, and work that needs retry or repair. Timeout and
Ctrl+C stop waiting and clean up its inspection processes, temporary resources,
and locks. Timeout does not establish Task failure. Submitted jobs can remain queued or running
after any unsuccessful wait. A nonzero exit does not establish that jobs stopped.

### Task indexes and individual job logs

```sh
gwflow logs                         # all declared and recorded Tasks
gwflow logs hello                   # current submissions in its current attempt
gwflow logs hello --details         # full identities, paths, pinned commands
gwflow logs hello other 'batch__*'   # grouped, deduplicated Task indexes
gwflow logs hello --history         # include earlier retries and attempts
gwflow logs hello --history --details # expand current and historical indexes
gwflow logs hello__write --no-pager
gwflow logs hello__write --stderr --no-pager
gwflow run hello --dry-run --details # separate Next action and reason
```

Local stdout and stderr are written to files during execution. Logs use gwf 3's
hashed subdirectories under `.gwf/logs/`. Use the log commands or displayed paths
to find them. The worker does not retain entire logs in memory. Output appears
when the program and execution runner flush their buffers, so streaming does
not promise immediate delivery. The browser's live follow reads newly available
file contents. It cannot force a program or runner to flush output.

On Slurm, `backend.slurm.log_mode` controls both streams. The default `full`
mode writes separate stdout and stderr logs for each Submission. The `merged`
mode writes both streams to the stdout log. The `none` mode discards both
streams. These destinations take precedence over `SBATCH_OUTPUT`, `SBATCH_ERROR`,
and output or error options in a target's `slurm_args`.

Task indexes show the current recorded attempt and current submissions of its
computation, preparation, and completion jobs, with failures first. Compact rows
identify each public job, its observed state, and availability of stdout and
stderr. Guidance includes commands for both streams and a separate run preview.
Add `--details` for the full attempt and submission names, backend identity and
job ID, stream paths, and commands pinned to each available exact submission.
Missing streams remain visible, including their expected paths when a submission
is recorded. Indexes never concatenate streams. Earlier retry submissions and
attempts are excluded from the current index.

Add `--history` to include earlier submissions in the current attempt and all
recorded submissions in previous attempts. Each historical group identifies its
attempt, and each job entry is marked historical, keeping resolved failures
separate from current work. Retrying a job can preserve the Task attempt while
creating a distinct submission; the index shows both identities. Historical
streams use exact submission commands, so they remain readable after retries,
fresh attempts, and managed work cleanup. `--history` supports the same exact,
multiple, pattern, and bare all-Task selection, including removed Tasks.
An earlier attempt interrupted before job admission is listed with no recorded
submissions. The current rows stay compact; historical rows retain full attempt
and submission identities and pinned stream commands. Combine `--history` with
`--details` to expand both current and historical indexes with backend identifiers
and paths.

Task names and quoted patterns use the same selection language as other managed
commands: every selector must match, and overlapping matches appear once. With
no selectors, all declared and recorded Task names are selected. Factory groups
and job names do not expand into Tasks. Declared Tasks without an attempt report
"no recorded work". Removed Tasks remain selectable, marked "no longer declared";
restore their declaration before using the run preview. Logs fail explicitly if
a selected Task name is also a retained public job or historical submission name,
including names from previous attempts.

One exact public job or submission name reads an individual stream: stdout by
default or stderr with `-e`/`--stderr`. Use `--no-pager` to pipe or save the
selected log byte-for-byte. It copies the file in chunks, preserving line
endings, escape sequences, and binary data. Workflow-loading diagnostics go to
command stderr, including when `--stderr` selects the job's stderr file. A public
job name follows its current submission in the selected workflow, including when
several workflow files share a scheduler directory. Until that workflow submits
the job, its streams are unavailable. An exact submission name keeps pointing
to the same log after a retry. Multiple selectors always select
Task indexes. `--stderr` on an index is a usage error because indexes already show
both streams. Missing streams are marked in indexes and are errors when requested
individually. Logs remain in `.gwf/logs/` after work cleanup; exact earlier submission
names continue to read their logs directly.
If a removed public name belonged to several Tasks and its recorded owner is
ambiguous, use an exact submission name from `gwflow logs TASK --history --details`.
`--history` and `--details` are only for Task indexes; combining either with an
individual job or submission request is a usage error. For example,
`gwflow logs hello__write --details` points to `gwflow logs hello --details` for
identifiers and paths and `gwflow logs hello__write` for stdout. Generated commands
preserve explicit workflow and backend options. Reading an exact historical
submission does not require `--history`. Individual streams retain their normal
paging or `--no-pager` behavior without index headings.

Log inspection neither acquires images nor invokes execution planning, and it
preserves Task records, work, and retained outputs. If scheduler observation fails
or times out, indexes still show recorded jobs and available streams, marking live
state unavailable. Missing or expired scheduler state never establishes inactivity.
Use the displayed `run TASK --dry-run --details` command for the planner's Next
action and reason; that separate preview retains its normal image-acquisition and
planning behavior. Human-readable reports are the supported interface, not a stable
machine-readable schema.

### Cancelling current Task work

```sh
gwflow cancel hello --dry-run       # preview current admitted jobs
gwflow cancel hello                 # request without an interactive prompt
gwflow cancel hello --details       # request and keep every per-job receipt
gwflow cancel hello other 'batch__*'
gwflow cancel '*'                   # explicitly select all Tasks
gwflow run hello --dry-run --details # inspect ordinary recovery after inactivity
```

Cancellation requires explicit Task names or quoted patterns. Every selector
must match before any request is sent, and overlapping selections are addressed
once. Names come from current declarations and recorded Tasks. Removed Tasks
remain selectable and are marked "no longer declared"; a declared Task without
an attempt reports "No admitted work to cancel" successfully.

Requests address admitted computation, preparation, and completion jobs in each
Selected Task's current recorded attempt. This includes earlier submissions
within that attempt, such as a recovered submission that the backend reports
as active again. They do not add upstream Tasks,
expand downstream, or inspect older attempts for cancellation eligibility.
Completed work and retained outputs are preserved. The backend controls the
disposition of dependent jobs; Slurm configurations need not automatically
cancel them. Select any additional Tasks explicitly when needed.

`--dry-run` shows the requests without sending them. Actual cancellation returns
after reporting backend request outcomes, without polling for jobs to stop.
An accepted request says the job may still be stopping; only available backend
evidence is reported as confirmed inactivity. Missing live state can still
permit a request when the recorded submission and backend job identity are
known and consistent. Conflicting or unresolved identities receive no request.

If you select the local backend and Slurm reports a selected Submission as
active, the report identifies that Submission and both preview and cancellation
exit nonzero. Use `gwflow -b slurm cancel TASK --dry-run` to preview its
cancellation on Slurm. A mixed selection still addresses eligible local jobs.

Managed local workers stop each selected job's command and descendant processes
before reporting cancellation as complete. This includes commands inside
containers. The job remains active while termination is underway. If the worker
cannot establish termination, retry, replacement, and cleanup remain blocked. Stopping the
workers also stops the jobs they own. Unselected Tasks keep running when you
cancel a selected Task.
Workers report each full Submission name with its state. A reused numeric job ID
cannot authorize cancellation of another submission or establish inactivity of
the original work after a worker restart.

Reports lead with each Task's outcome and counts. Identical routine outcomes
share a summary, such as "No admitted work to cancel" followed by "All 4 jobs
confirmed inactive (completed)". Mixed outcomes identify the affected public
jobs individually. Recorded success without current inactivity evidence says
"Recorded successful work; live state unavailable." It does not establish that
the job has stopped.

If gwflow previously observed a canceled producer Completion on Slurm and its
accounting row has expired, the receipt identifies the recorded cancellation,
the exact Submission and its saved backend job ID. Current inactivity is
unverified. This also applies to an earlier Completion Submission after a
same-attempt retry. When cancellation cannot verify its identity, the receipt
includes the recorded outcome alongside the unresolved identity and the
command returns an incomplete result. A job ID recovered from the saved
cancellation is for display only. Other selected jobs keep their individual
outcomes.

Add `--details` to the original cancellation invocation for every per-job outcome
and available full attempt, submission, and backend job identities. Default
reports retain these identities for failures or uncertainty. Previews
and accepted requests always include the exact Submission name and available
backend job ID, even when several submissions share a Public job name. Do not repeat a
mutating cancellation to obtain details about a previous invocation. `--plain`
prints undecorated output; redirected reports are automatically plain. Receipts
go to stdout, while operational errors and diagnostic tracebacks go to stderr.
An interrupted invocation keeps accepted requests, unconfirmed request outcomes,
and the current Task's unprocessed-job count visible.

Other identifiable jobs are still addressed when one identity is unresolved or
one request fails. Each failure is reported, and the command exits nonzero even
when other requests succeed. Accepted requests are not rolled back. Request
acceptance never authorizes replacement, recovery, or cleanup that requires
inactivity. Cancellation does not delete work or create persistent pause state:
after the ordinary inactivity conditions hold, a later `gwflow run TASK` can
retry or recover eligible work without a resume operation.

## Containers

Targets can select a deployment-provided local Apptainer SIF explicitly:

```python
@task_template
def container_example_task():
    task = Task(inputs=[])
    run = task.target("compute", inputs=[], outputs=["out.txt"], image="images/tool.sif")
    run << "image-tool > out.txt"
    task.retain("result", source=run.output("out.txt"), path="out.txt")
    return task

gwf.task(container_example_task(), alias="container_example")
```

The image must provide `/bin/bash` and every authored-command dependency; it
does not need gwflow or the host Python environment. Only the authored command
runs in Apptainer, with `/bin/bash -e` and private work as its current directory.
Preparation, output checks, transfer, and Completion run on the host. Omit
`image` to keep host execution. Image selection is per target, without Task or
Workflow defaults. Container targets and their Task's
preparation/completion jobs require gwf's ordinary `Bash` executor; inherited
custom executors at these boundaries are rejected before submission.

Use `docker://` for Docker or OCI container images. Apptainer converts the
image into a local SIF. The reference can select a tag or a digest.

```python
run = task.target("compute", inputs=[], outputs=["out.txt"],
                  image="docker://ubuntu:24.04")
run << "printf 'hello from the image\\n' > out.txt"
```

The [bioinformatics example](../example/README.md#container-images) uses
digest-pinned Docker references for every computation target. An image name
without a transport prefix is a local pathname.

Use `oras://` when the publisher has already built the Apptainer image as a
single SIF file. Copy the full digest-pinned reference from the release into
`image=`. In this example, `<manifest hex>` stands for the 64 lowercase
hexadecimal digits in the publisher's registry manifest digest.

```python
mapping_image = "oras://ghcr.io/moma-auh/gwflow-task-map-dna-mapping@sha256:<manifest hex>"
run = task.target("compute", inputs=[], outputs=["out.txt"], image=mapping_image)
run << "samtools --version-only > out.txt"
```

An ORAS reference requires `@sha256:` and the digest, even when it includes
a tag. In `oras://registry.example/tools/demo:v1@sha256:<manifest hex>`,
the digest selects the image to pull. The manifest identifies the published
SIF in the registry. If a release contains images for several CPU architectures,
use the manifest digest for the tested SIF for your cluster's architecture.
A publisher can also supply a checksum of the SIF file
itself. The `image` argument needs only the pinned reference.

For private images with either transport, configure Apptainer credentials on
the frontend before the first pull. Apptainer manages the credentials and
supplies them for the registry host. See
[private registry access](operating.md#private-registry-access).

The frontend acquires a missing image through `apptainer pull` and publishes a
complete local SIF in `~/.cache/gwflow/images`. Set `GWFLOW_IMAGE_CACHE` to choose
another cache directory; this is the sole gwflow cache-location override.
Relative overrides resolve from the Workflow directory, and persisted image
bindings are absolute. Keep the cache outside managed work, results, and
bookkeeping storage, at the same shared path on frontend and compute nodes.
Frontend and compute-node CPU architectures must match. Workers execute the
cached SIF and never download it; there is no architecture override.

Pulls report their start and either completion or failure on stderr, including
during `gwflow status`, `gwflow run --dry-run`, and `gwflow run`. Failure messages include
the image reference and error. Reusing a cached image is silent.

The same explicit reference shares an entry across a user's workflows and
Task names. Different reference spellings select different entries, even if
they refer to the same registry image. A present usable entry needs neither
registry access nor Apptainer for planning; actual execution still requires
Apptainer. Tags are not polled or refreshed when their remote content moves.
Only a missing entry is pulled. A present unusable entry is reported without
replacement, and a failed pull leaves a retryable cache miss. A failed image
dependency within the Execution scope blocks new submissions for that invocation.
Images needed only by unrelated Tasks are not acquired and do not block a
selected run or status request.

Concurrent frontend processes coordinate acquisition separately for each
reference, including across workflow directories. Waiting planners reuse a
complete entry published by the owner; they cannot consume its private partial
output. Failed or interrupted owners leave a retryable miss, and later callers
can acquire it without manual lock repair. Coordination ownership is released
when the frontend exits; its external pull process does not keep that ownership.
The cache filesystem must support atomic file publication and advisory locks
between the frontend processes sharing it, including across hosts when relevant.
An interrupted process may leave private temporary files, which are never
selected as cache entries.

gwflow never evicts published images, including during work cleanup and fresh
attempts. Users control removal and must keep images stable while jobs use
them. Removal can affect several workflows; reacquisition can change local
metadata even for a digest-pinned source, requiring fresh computation under
the ordinary Input baseline rules. There is no refresh or cache-cleanup command.
User-initiated removal is not coordinated with workflows or acquisition.
Sharing a writable cache between different users is outside the supported scope.

Relative images resolve from the Workflow directory, including symlinks and
paths containing spaces. Each declared image alias is an implicit External
input of its Task, outside managed work, results, and bookkeeping storage.
Images do not become staged data inputs, command bindings, or extra source
mounts unless also explicitly declared as data inputs. Each target's image
binding is part of the declared Task structure. Adding, removing, or changing
that binding requires a fresh attempt for the whole Task. This applies even
when two aliases resolve to the same file.

Preparation accepts the image alias, resolved absolute destination, size, and
nanosecond modification time in the ordinary immutable Input baseline. Changes
before the first baseline are accepted by preparation; retries cannot replace
an accepted baseline. Execution uses the baseline's resolved image path.
The ordinary input checks apply during computation admission, finishing,
transfer continuation, repair, and Reuse, including after work cleanup.
Retargeting an unchanged alias, size changes, and forward or backward mtime
changes require fresh computation under the existing ownership and activity
guards. Unavailable images block planning and preserve results; restoring
matching observations permits ordinary retry or repair. Status and
dry-run describe these decisions without updating Task evidence; resolving a
missing registry image may invoke Apptainer on the frontend.

Restoration and reacquisition have the same comparison rules. Restoring an image
at its previous resolved path with matching size and modification time permits
cleaned Reuse, successful-branch retry, transfer continuation, or result repair
as appropriate. A missing registry image is acquired before those decisions,
even after internal work has been cleaned. Failure leaves the old lifecycle
evidence and retained results intact and blocks new submissions in the assessed
Execution scope.
A successful pull alone does not validate older work: even the same digest source
can produce a SIF with different local metadata and require a fresh Task attempt.

An image change refreshes the whole owning Task, including successful branches
of a partial attempt. Its consumers follow the ordinary producer-attempt rules,
even if regenerated retained files have matching metadata; independent Tasks
remain reusable. Active jobs, active consumers, and unresolved submissions keep
their existing protection against replacement. Changes after baseline publication
are checked again by workers, which never acquire a replacement image. A later
frontend invocation resolves the dependency and plans recovery or a fresh attempt.

Deployments must keep images stable while jobs use them. Metadata observations
are neither content hashes, locks, nor snapshots; changes preserving all
observed fields can remain undetected. Managed Completion still requires checked
execution and retained-set installation; these observations do not certify
scientific output correctness.
The frontend and computation nodes must see the image, inputs, and managed
storage. The supported validation profile is Linux local workers and Slurm,
Python 3.12, gwf 3.0.0, and Apptainer 1.5.4. See the
[validation guide](validation/README.md) for setup and repeatable checks,
and the [registry acceptance record](validation/registry-images/acceptance.md)
for recorded frontend acquisition, warm-cache execution, and worker baseline
enforcement on both backends.
Configure the same shared storage paths on all
hosts. Local device numbers may differ, including on BeeGFS clients; gwflow does
not compare them across hosts. Directory inode numbers are used within those
trusted locations to recognize interrupted transfers and recorded work.

Container commands use `--cleanenv` and the image environment; ordinary inherited
`PYTHONPATH` is excluded while deliberate Apptainer environment overrides remain
usable. Managed TMPDIR is explicitly supplied in writable execution-private
storage alongside execution work, takes precedence over deployment TMPDIR
settings, and remains until eligible work cleanup. Concurrent executions get
separate directories even when they write the same temporary basename.

With `Workflow(managed_tmpdir=False)`, a set job-environment `TMPDIR` is explicitly
forwarded and its directory is requested writable inside the container. The
deployment supplies that directory, which may be node-local and may contain
spaces in its pathname. It is outside gwflow's cleanup ownership. If job TMPDIR
is unset, gwflow leaves image/Apptainer defaults in effect. Host targets keep
their ordinary inherited TMPDIR behavior under the same opt-out.

Ordinary system temporary directories are not redirected to managed work.
Commands that ignore TMPDIR retain deployment scratch behavior, and their
temporary files carry no managed-cleanup promise. Tools must honor TMPDIR or be
configured to use it. These settings add no independent environment Reuse key.
Missing Apptainer, unusable images,
missing image software, and nonzero exits fail through normal target logs with
target/image diagnostics and no host fallback. Files written before failure
cannot establish successful execution or Completion; zero exit still requires
the complete declared regular-file output set. Existing work cleanup and Reuse
apply to container Tasks as well.

Ordinary inputs of a container target are staged as symlinks in its
private work directory, using the declared input basenames. Target-output
references use their output filename; retained-output references use the
producer's retained pathname, rather than the public output name. `shell()` bindings
continue to name the original inputs and render to these staged files, with the
same quoting contract. Literal commands may use their basenames directly.
gwflow tracks the effective mapping from staged paths to inputs as Task
structure. Managed Tasks always track computation command text separately.
Duplicate effective paths, invalid managed relative paths, and input/output
collisions (including file/directory ancestry) are rejected before submission.
For a logical input, the staged path names its [descriptor](#logical-inputs).

For a tool expecting `genome.fa` beside `genome.fa.fai`, declare both source files
in the Task boundary and target inputs. Both are then staged under those names;
gwflow does not discover companions or silently rename conflicting inputs.
Targets without `image=` continue reading their inputs in place.

Use `stage_as={relative_path: original_input}` to choose names or subdirectories
for already-declared target inputs. Unmapped inputs keep their default basenames.
For example, two `summary.csv` inputs can be assigned `sales/summary.csv` and
`returns/summary.csv`. An explicitly declared companion pair can share a directory:

```python
reference, index = "data/reference.fasta", "indexes/reference.index"
@task_template
def companions_task():
    task = Task(inputs=[reference, index])
    read = task.target("read", inputs=task.inputs, outputs=["out.txt"],
                       image="images/tool.sif",
                       stage_as={"ref/genome.fa": reference, "ref/genome.fa.fai": index})
    read << shell("cat {reference} {reference}.fai > {out}",
                  reference=reference, out=read.output("out.txt"))
    task.retain("result", source=read.output("out.txt"), path="out.txt")
    return task

gwf.task(companions_task(), alias="companions")
```

Bindings still name the original input; the command receives its staged path,
quoted as a shell argument. Relative nested names and spaces are supported.
Each target input has exactly one effective staged path: overrides replace
defaults and add neither dependencies nor extra aliases. Undeclared references,
multiple assignments to one input, and collisions between defaults, overrides,
or outputs are errors. Paths follow the existing managed relative-path rules;
file/directory ancestry collisions are also rejected.

Changing the effective layout requires a fresh Task attempt under the existing
activity and ownership guards. Mapping order and an explicit override equal to
its default do not independently invalidate Reuse. Nonempty `stage_as` without
`image=` is an authoring error.

Host and container targets can be connected within one Task using the same
references. For example, with two deployment-provided images containing Bash
and the commands shown:

```python
@task_template
def mixed_task():
    task = Task(inputs=[])
    seed = task.target("seed", inputs=[], outputs=["seed.txt"])
    seed << "printf 'hello\\n' > seed.txt"
    upper = task.target("upper", inputs=[seed.output("seed.txt")],
                        outputs=["upper.txt"], image="images/text.sif")
    upper << shell("tr '[:lower:]' '[:upper:]' < {source} > {out}",
                   source=seed.output("seed.txt"), out=upper.output("upper.txt"))
    count = task.target("count", inputs=[upper.output("upper.txt")],
                        outputs=["count.txt"], image="images/count.sif")
    count << shell("wc -c < {source} > {out}",
                   source=upper.output("upper.txt"), out=count.output("count.txt"))
    report = task.target("report", inputs=[count.output("count.txt")], outputs=["report.txt"])
    report << shell("cat {source} > {out}",
                    source=count.output("count.txt"), out=report.output("report.txt"))
    task.retain("report", source=report.output("report.txt"), path="report.txt")
    return task

producer = gwf.task(mixed_task(), alias="mixed")
```

Another Task can declare `producer.outputs["report"]` in its boundary and target
inputs, bind that same reference in `shell()`, and select its own image. Its
staged link reads the selected producer's checked retained result, so the
producer's eligible work can be cleaned before adding the consumer. Within a
Task, staged references read checked committed upstream outputs. Internal
intermediates remain unavailable as cross-Task dependencies.

An image change that requires a fresh producer attempt also affects Tasks that
consume its retained outputs. Each consumer bound to the previous attempt
needs a fresh attempt when it next runs, even if the retained files have
identical metadata. Selecting the producer alone leaves its downstream
consumers outside the run. Unrelated Tasks remain eligible for Reuse.
Existing active job, active consumer, uncertain admission, and ownership
protections apply to image-driven replacement, including consumers removed
from the current workflow.

gwflow stages links to the checked resolved sources and requests their parent
directories read-only, plus writable private work and managed TMPDIR. Sources
behind file or parent-directory symlinks remain readable. A source directory may
contain the private work directory: its source mount stays read-only while the
explicit work and scratch mounts are writable. Tools needing writable input
data must copy it into private work themselves.

Ordinary Apptainer, site, and environment mounts remain in effect. Source-directory
mounts can expose neighboring files; accessibility does not add a declared
dependency or a Reuse key. These requested permissions do not promise individual
file isolation or audit every alternate writable alias supplied by the deployment.
Deployment owners are responsible for conflicting mount settings.

## Lifecycle and recovery

A scheduled preparation job precedes computation and records each input alias,
resolved destination, byte size, and nanosecond mtime. It observes changes made
before it runs. Its first committed baseline is immutable, including across
preparation retries. An interrupted preparation can restart when all admitted
jobs are confirmed inactive and computation has not started. Changed inputs
prevent continuation and results installation under the old attempt; an ordinary
run starts fresh work once conflicting activity has settled and inputs are valid. Neither input
locking nor snapshots nor an atomic observation of multiple files is promised.
`preparation_defaults` and `completion_defaults` overlay Workflow defaults for
the respective scheduled jobs, independently of Task computation defaults.
Inspect preparation logs with `gwflow logs copy__gwflow_prepare --no-pager`.

A zero command exit and every declared output being a regular file are required
before the output set commits. Finishing copies retained files into private
staging and installs the complete set in `results/hello/` before recording
Completion. Retained files are independent copies; only declared retained files
appear in results. Scratch, work outputs, and execution IDs remain in work or
bookkeeping. A Task may retain no files but still requires checked computation.

This Completion is checked evidence for the exact attempt and successful
executions, its input baseline and complete installed retained set. Existing
files, timestamp freshness, or a scheduler's success state alone cannot establish
it. Compared with the earlier gwf-style freshness behavior, the managed lifecycle
requires this execution and installation evidence before a Task can be reused.

An ordinary `gwflow run` recovers interrupted finishing under the same Task attempt
without repeating verified computation. Partial copying restarts as a complete
copy from checked work; a fully prepared set can be installed directly. After
installation, recovery checks the exact operation, directory ownership, complete
file set, and separately recorded destination metadata before recording
Completion. With this evidence intact, it can finish even after work removal.
Consumers wait for valid Completion and successful record compaction.

When installed association or copied metadata is insufficient, recovery rebuilds
the whole set from valid work only after checking inactivity and consumer
protection. Missing ownership evidence blocks removal. Invalid work requires
another computation execution: an eligible partial attempt retries its targets,
or a fresh attempt starts when the previous finishing state cannot be continued.
Changed tracked inputs, commands, or structure also follow the fresh-attempt
rules. `status` and dry-run identify transfer recovery without
restarting copying or changing records. Unknown submissions remain protected.

Every completion operation requires record compaction, including Repair and
completion retries. The completion job first establishes valid Completion. It
then consolidates all logical records, removes redundant files and empty metadata
directories, and publishes success with the compacted state. Each successful
attempt retains at most `record-state.json` and `records.lock` in its attempt
directory. Shared workflow bookkeeping, logs, and data directories are counted
separately. Failed submissions, operator recovery, exact submission names, and
historical log references remain available after scheduler history expires.
Late acknowledgements and cleanup update the compacted document directly.

If compaction fails, the completion job exits nonzero and dependent jobs remain
blocked. Valid retained outputs alone cannot authorize Reuse. Status and dry-run
report `record compaction unfinished`; ordinary `gwflow run` retries only
completion under the same attempt once activity and uncertainty checks permit it.
The retry rechecks inputs, outputs, producers, and definitions. Valid computation
and installed results are preserved. A known scheduler failure or cancellation
still requires retry, even if the worker published compacted records before it
stopped. With either backend selected, gwflow checks the admitting Slurm
scheduler for the exact completion Submission. A local consumer waits for a
successful completion retry. While Slurm still reports the completion job as
active, local execution is blocked because the local scheduler cannot attach a
dependency to it. Once Slurm history expires, valid checked Completion and
successful compaction can establish Reuse. Compaction is automatic, with no
opt-out or maintenance command.

Results and bookkeeping must survive work removal. An unchanged completed Task
can be reused without its work. A subsequent fresh attempt recreates an absent
work root with new recorded ownership before removing any previous results.
When a run needs a missing work, results or staging root, it records a private
replacement directory. Before installing each root or finishing an interrupted
installation, it checks for active or unresolved Submissions across all recorded
Tasks, including Tasks outside the Execution scope. A blocked run preserves the
recorded directory for retry. An unexplained replacement root is rejected.
Recreation requires atomic no-replace directory rename on the root's
filesystem. If `RENAME_NOREPLACE` is unavailable, gwflow preserves the pending
replacement and stops before invalidating results. Keep that directory and
the bookkeeping intact and retry once the runtime and filesystem support
the operation. Root recreation must install the exact recorded directory
at a fixed path, so it cannot use the private namespace available for file
cleanup.
If a required root goes offline during a run, retry after restoring
storage access so the frontend can assess recreation. Before each backend
admission the frontend checks the required roots and, for jobs that need Task
work, the recorded workspace. A prepared transfer can still install its checked
set after work removal.
If the work or staging root was missing, retained results can still exist.
Removing a previous retained set during fresh initialization, Repair or resumed
transfer requires a separate check of its producer and consumers. A missing
results root has no installed set to remove.
Incomplete attempts, damaged results, and uncertain submissions fail explicitly when
the required ownership or execution evidence cannot establish a safe next action.
Use the managed `gwflow` commands; ordinary `gwf.Workflow` commands retain their
own behavior under `gwf`.

Interrupted submissions are reconciled by ordinary `gwflow run`. Each backend
admission has a unique job name and durable intent identifying its backend,
operation, and dependency generations. Acknowledged IDs, saved gwf tracking,
and matching execution evidence let submission continue without repeating
accepted work. The pinned local and Slurm backends can also recover activity
from an acknowledged ID when frontend tracking was interrupted.

A failure known to precede the backend call permits another admission. An
arbitrary backend exception, missing ID, or `UNKNOWN` scheduler state does not
prove rejection or inactivity. Unresolved submissions block run with the Task
and submission name. Status and run preview show the same decision without
modifying managed records. Later matching execution evidence can resolve
uncertainty automatically, and expired scheduler history does not invalidate
checked Completion.

For fresh Slurm attempts, the [default admission policy](operating.md#slurm-submission-identity)
uses producer Completion IDs acknowledged and saved in this run as mandatory
`afterok` dependencies. With `run --strict-admission`, or when the default
policy falls back to full checks, gwflow rechecks each producer's exact Slurm
Completion Submission before each consumer job. If Slurm reports cancellation
or failure during these checks, gwflow records it and stops the run. The producer
must retry Completion even if that scheduler entry later expires. A successful retry keeps
the producer's valid computation. Retries require inactivity for every execution
being replaced.

For uncertainty that cannot be resolved automatically, investigate the scheduler,
job logs, and execution environment. Establish that **all jobs in the Task are
inactive**, including preparation, computation, completion, and queued jobs.
Requesting cancellation alone does not establish this. Then use:

```sh
gwflow recover hello
gwflow run hello --dry-run
gwflow run hello
```

`recover` accepts one exact Task name and no recovery flags or extra arguments.
There is no interactive confirmation: invoking it is the operator's assertion of
whole-Task inactivity, including when automatic observations are unavailable.
Any observed queued or running job in that Task prevents recovery, even an
unrelated successful sibling. Recorded Tasks removed from the workflow can be
recovered; restore their declarations before previewing or running them.

Recovery starts with the resolved count and the operator's whole-Task inactivity
assertion, followed by the full current-attempt UUID and every exact resolved
submission. It preserves original submission evidence and records each
intervention durably. It covers
all unresolved admissions in the current recorded attempt, including earlier
retry submissions in that attempt, and leaves historical attempts unchanged.
During interrupted initialization the current attempt also records resolutions
for earlier Submissions of the same Task that still protect the transition.
Each such receipt identifies its source attempt and exact Submission.
Repeated invocation with nothing unresolved explicitly reports a no-op. If a
write or backend close fails, the report retains confirmed resolutions and marks
any interrupted write as unconfirmed; investigate the error before repeating
recovery. Backend-observation failures remain visible. Resolution applies only
to those admissions; new submissions and later positive activity remain subject
to ordinary checks.
Immediately before sending a retry or continuation to the backend, the frontend
checks earlier Submissions of that attempt again. Before admitting a consumer,
it checks earlier Submissions of the exact bound producer attempt for each
consumer job. A still-selected running dependent Completion also blocks
computation retry.

Status and run list every affected Task and complete unresolved submission name,
then give one shared investigation notice and context-preserving recovery commands.

Recovery submits no jobs, cancels none, and does not establish successful
execution or Completion. Ordinary preview/run determines retry, Repair, or
finishing from checked work. Successful siblings remain valid when their inputs
and commands match; unchecked outputs never become successful by assertion.
Changed commands or inputs, missing valid sources, storage ownership, and active
or uncertain consumers still govern subsequent actions. This is not a generic
repair command for corrupted or unowned state.

Within a Task, declare upstream outputs as target inputs and bind those same
references into commands:

```python
count = task.target("count", inputs=[read.output("copy.txt")], outputs=["count.txt"])
count << shell("wc -l < {source} > {out}", source=read.output("copy.txt"), out=count.output("count.txt"))
```

Add targets before registering the Task. References resolve to checked committed
output sets; target-local filenames can repeat in different targets. Foreign
references, undeclared inputs, and cycles fail before submission. Finishing
waits for every branch, including targets whose outputs are not retained.

An ordinary run retries failed or interrupted targets in the same eligible
attempt, with new execution directories and private temporary storage. Valid
successful siblings are preserved. Replacing an upstream execution also
replaces its dependents, even if regenerated files have matching metadata.
An unrelated running sibling can continue. Queued or running computation
dependents block replacement until they settle; run does not cancel them.
An already queued finishing job keeps its original bindings. Retry can proceed
while that job remains queued, but finishing is deferred until a later run after
the obsolete submission settles. If the scheduler leaves failed dependencies
queued, use `gwflow cancel TASK` to request cancellation of its admitted work
and wait for confirmed inactivity before running again.

Retries require the original input baseline and workspace. Resource changes
permit continuation. Structural changes and command changes require a fresh
whole-Task attempt, including successful siblings. Unchanged commands retain
eligible retry progress. Interrupted output sets without success evidence are
rerun, and abandoned work remains owned for later cleanup.
Status and dry-run show planned retries without allocating executions.

The same retry rules apply to container commands. Correcting a deployment
problem while keeping the selected image identity unchanged permits an ordinary
retry with fresh private work and TMPDIR, preserving eligible successful siblings.
Nonzero commands, unusable images, missing image software or Apptainer, and
invalid output sets establish no successful execution; there is no host fallback.
A changed selected image instead requires a fresh whole-Task attempt, including
previously successful targets, even if their commands are unchanged.

An ordinary run starts a fresh attempt when declared structure, tracked commands,
input metadata, or a bound producer attempt changes. Declaration order alone does
not count as a change. Refresh selected exact Task names, or every Task, with:

```sh
gwflow run hello --force --dry-run
gwflow run hello --force
gwflow run --force
```

Force refreshes Selected Tasks, including every descendant of a selected
composite. Required upstream Tasks outside the selected subtrees undergo
normal checks and may be reused. A selected producer run does not add downstream
consumers; when those consumers are later considered, a changed producer attempt
requires fresh computation even if retained-file size and mtime are identical.
Inner-target selectors, groups, and dependency bypass are unsupported.

Starting a fresh attempt removes that Task's previous results before submitting
jobs. Dry-run discloses this removal without changing files. Run
validates the whole workflow, ownership, and conflicting activity first. Active
Tasks, active consumers, and unresolved admissions block conflicting replacement;
force does not cancel or duplicate their jobs. Old disposable work remains owned
by its old attempt for later cleanup.

Planning and the final check before replacement require evidence that each
failed Slurm Submission of the Task being replaced has stopped. This applies
to both forced replacement and a fresh attempt required by a tracked change.
A failed Slurm consumer also protects the producer attempt it reads, even
outside the Execution scope. If scheduler history for that Task's current
attempt has expired, independently establish whole-Task inactivity and run
`gwflow recover TASK`. A later queued or running observation still blocks
replacement. If initialization was interrupted after a new attempt was
selected, resuming it also checks the previous attempt. A failed Submission
in that earlier attempt needs exact terminal scheduler evidence or a recovery
receipt. If its accounting has expired, investigate the reported Task and
Submission, independently confirm whole-Task inactivity, then use
`gwflow recover TASK` on the selected attempt. Preview and resume with an
ordinary run. A separate consumer requires its own investigation and recovery.

Initialization records the selected attempt and previous result ownership before
removal, then records readiness before admission. An ordinary invocation resumes
an interrupted initialization under that same identity. Preview checks ordinary
external inputs and the selected files for logical inputs. Run checks them
again before removal. If a file is missing, restore it and rerun to continue
with the selected attempt. A changed pending definition requires new
initialization. Failure after removal leaves the previous
results absent; there is no rollback. Invalid ownership evidence or substituted
managed links block removal.

When retained files are missing or their size or modification time changes,
ordinary run repairs the complete result set from verified committed work. Repair
preserves the Task attempt, uses a new transfer operation, and may overwrite manual
edits. The old Completion becomes ineligible before repair is admitted. The whole
replacement is copied privately before installation intent is recorded and the
owned damaged set is removed. Interrupted copying, removal, installation, and
Completion recording resume under that operation. Active or uncertain producer
work and consumers block repair, including consumers omitted from the loaded
workflow. Immediately before replacing an installed set, the Completion job
checks the admitting schedulers again for the producer attempt and its recorded
consumers. This also applies when resuming an interrupted transfer. If activity
is unresolved, the old set and the prepared copy remain available. Once the
conflict clears, `gwflow run` retries Completion on the same attempt. A consumer
verified as queued behind that exact Completion can stay queued during installation.
Slurm must still report a mandatory `afterok` dependency, directly or through
pending jobs, on the running Completion. A changed or cleared dependency that
allows the consumer to start independently keeps the old results protected.

Suppose cleanup removed Join's diagnostics and stopped before marking its
work for removal. The absent diagnostics alone allow Reuse. If the summary
is damaged later, `gwflow run Outside --dry-run --details` distinguishes the
damaged summary from the cleaned file. Repair requires checked work for
**both** files and restores them together. Readers of either file protect
the whole installation. This includes earlier Submissions of Outside even
if its declaration has been removed. After an interruption between removal
and installation, the worker checks for readers again before installing.

The cleanup record still describes the previous installation. Restored
diagnostics stay until another explicit cleanup. Compare the attempt IDs
in `gwflow status --json '*'` and the Submissions in
`gwflow logs Pair/Join --history`. A successful Repair keeps Join's attempt
and adds a new Completion Submission. If work cleanup has already started,
even intact leftover files cannot supply Repair. Join needs a fresh attempt,
and Outside must recompute when next selected.

If the required work or its success evidence is missing or invalid, run starts a
fresh attempt and recomputes. Changed commands also require fresh computation
instead of Repair or continuation of interrupted finishing. Consumers with an
existing input baseline defer comparison during same-attempt repair. When a
Task is deferred, its downstream Tasks also wait, including newly declared
Tasks and Tasks with changed commands. Existing attempts keep their retained
files, and new Tasks receive their first attempt after a later run reassesses
the chain. Independent Tasks in the execution scope can still proceed.
Restored metadata that still matches permits consumer reuse. Different destination
timestamp precision can instead require new consumer computation, even though the
producer attempt stays the same. Missing results or staging roots are recreated
only after guarded ownership and inactivity checks.

Container result repair is a host-side transfer from checked work; it does not
rerun authored commands or require Apptainer in the finishing job. All selected
images must still match the accepted Input baseline at planning and during
scheduled finishing.
An unavailable image blocks repair or continuation while preserving existing
results; restoring matching identity resumes the usual decision. A changed image
requires fresh computation instead of repairing from older work. Previews make
the same distinction without Task mutations, and run observes metadata again.
Scheduled lifecycle jobs apply ordinary input checks to images. Deployments
must still keep images stable while jobs use them; checks are not locks.

## Cleanup

Use `gwflow clean` to preview work cleanup. The report summarizes eligibility and
states that no files were removed. It groups every recorded attempt under its
Task, including older and failed attempts, with outcome/reason first, full UUIDs,
workspace and staging-group paths, and observed owned staging paths. These details
remain complete in narrow terminals and with `--plain`; redirected reports are
automatically plain. Positional exact Task names or
quoted globs select current and recorded-only Tasks, without adding upstream
dependencies. A declared Task without attempts reports no recorded work. Every
selector must match; unmatched selectors fail the whole request before deletion.
Add `--delete` for noninteractive removal of eligible work and internal outputs.

```console
gwflow clean
gwflow clean A B
gwflow clean 'sample_*'
gwflow clean A --plain
gwflow clean A B --delete
```

### Composite cleanup preview

Selecting a Composite Task includes its descendants. Selecting a child
includes only its own subtree. For example, `gwflow clean Pair/Join` inspects
Join alone, even when it reads files from Left and Right. A quoted glob such
as `'Pair/*'` matches descendants at every depth. The preview groups each
installed path under its ordinary owner and attempt. Work and Retained
outputs have separate eligibility counts.

Suppose Inner exposes Left's text for Join to read in Pair. Pair exposes
Join's summary as `report` and keeps the remaining files internal. If Join
fails, Left's and Right's text files stay available for retry. Inner's
Completion alone cannot release Left's file. After Pair succeeds and
all readers finish, `gwflow clean Pair` marks both text files and Join's
diagnostics eligible. The summary stays protected.
If any alias exposes Left's text through Pair to the Workflow, it stays
protected too. A file kept private within Inner needs only Inner's Completion.

Eligibility requires the current mappings, checked files and ownership,
the exact child attempts and successful Completion including record
compaction at the governing composite. An omitted owner or an older
attempt cannot authorize removal. Preview checks producers and readers
with their admitting schedulers, including queued jobs, earlier Submissions
and omitted readers. An unfinished reader that can still retry protects
its input even after its declaration disappears. Uncertain activity
protects the affected file.
A cancellation request alone cannot establish inactivity.

Preview neither submits jobs nor acquires images. A missing required image
can prevent validation. Completion never removes outputs automatically.
Use `gwflow clean Pair/Join --delete` to remove Join's unused diagnostics,
eligible work and staging. Use `gwflow clean Pair --delete` to include the
whole subtree. Explicit `--attempt` always selects work and staging alone.
Earlier installations without recorded file identities keep their outputs.

For child installations, gwflow checks the file and parent directory inodes
and the file's change time as well as size and modification time. Replacing
a file with a copy that has the same size and timestamp still requires
recovery. Device numbers are checked locally during removal.

gwflow records intent for each file before removing it. It rechecks ownership,
the installation, Completion, exposure and scheduler activity, then moves
the file out of its installed location.
It reloads the workflow in a separate process to catch declaration changes
during scheduler checks. Keep workflow loading free of side effects.

When available, Linux `RENAME_NOREPLACE` moves the file to a private name
in the same directory. On filesystems that lack this operation, including
some BeeGFS mounts, gwflow claims that name by creating a new owner-only
directory. It moves the file inside under a fresh random name. This requires
atomic directory creation and atomic file rename between directories on the
same filesystem. Both methods refuse an occupied cleanup name. Moving the
file preserves any replacement that arrives at the original path during
the move. A hard link followed by unlinking the original path could delete
that replacement. An open reader can prevent a move on some filesystems.
Close the reader before retrying.

gwflow verifies the moved file against the open original before deleting
it. Each confirmed removal stays with its installation in the compacted
records. Work cleanup starts separately after output cleanup.

Check the per-file outcomes after an interruption. Repeat the same
`clean --delete` command to finish a verified removal or continue with eligible
files. `Removed` and `Already removed` distinguish new removals from earlier
ones. A `Kept` file has a reason. Investigate `Uncertain` files before retrying,
especially changed paths or a missing file with no verified move. Never
recreate a removed file by hand.
Until the file's owner confirms removal, cleanup keeps its readers' work
and outputs. Repeat cleanup for the owner before cleaning a reader separately.
If cleanup stopped after claiming the private name but before recording a
verified move, gwflow cannot prove ownership of that name. It leaves the
bytes untouched and blocks replacement. Keep the results and bookkeeping
for investigation. After a verified move, retry checks the private directory
and file identities. gwflow records an empty private directory before
removing it so a retry can distinguish that removal from a missing directory
that might still contain the file.

An unchanged run can reuse the producer and its completed readers after
confirmed removal, even during partial cleanup. Selecting the producer alone
also leaves the cleaned file absent. Both planning and workers check the
reader's Input baseline against the producer's recorded installation for
that exact attempt and output. A newly added Outside can read Pair's original
report directly from Join without recreating either text file.

If Left's text was cleaned and Join's summary is later lost, Join can
still Repair it from its own valid work. The completion job checks the
same inputs and restores the results without reading Left's text again.

When a new computation or retry needs to read a cleaned file, gwflow
plans its recovery automatically. The same applies if a new mapping
exposes the file all the way to the Workflow. Run
`gwflow run Pair/Join --dry-run --details` after editing Join's command
to see which inputs need recovery and whose previous results would be
removed. Omit `--dry-run` to proceed.

* With valid checked work for the whole producer set, Repair restores
  every output on the same attempt. Readers with an existing Input
  baseline defer along with their downstream Tasks. Run again after
  Repair to reassess them. Matching restored metadata still permits Reuse.
* Once work cleanup starts, even leftover files cannot supply Repair.
  Missing or invalid work also requires a fresh attempt. gwflow follows
  the new computation's inputs upstream, reusing available files and
  regenerating cleaned inputs as needed. Unrecorded loss or damage
  still follows ordinary recovery rules.

For example, if only Left was cleaned and its work discarded, a changed
Join needs one fresh Left and can reuse Right. If another selected child
reads Left, both children use that same replacement. An unselected
reader stays untouched until its next selection. A fresh producer
attempt invalidates its bound readers and enclosing composites even
when the replacement has identical contents and timestamps.

### Work cleanup

Default cleanup removes only current completed work whose retained results still
match checked Completion and whose jobs are inactive. Failed, partial, superseded,
transferring, and repairable work is kept. Activity checks include earlier
Submissions in the attempt, including ordinary retries. If an earlier
Submission becomes active again, status and run identify it, and both cleanup
and replacement preserve its work. Active jobs are skipped; unresolved
submissions and insufficient ownership cause requested deletion to fail. A prior
preview does not authorize a later deletion: ownership, result validity, and
activity are checked again under the same frontend guard as submission. If
cleanup cannot establish inactivity before it removes the first directory,
a new deletion request leaves the work available for Repair.

Deletion reports count work removed in this invocation separately from already
removed, kept, and blocked/failed attempts. An initial refusal removes nothing.
An interruption preserves known removed paths and identifies remaining or
unconfirmed work, including a directory that may be partly removed. Read the
reported error before resuming deletion.

Cleanup removes the owned workspace and recorded transfer-staging directories,
including staging on configured storage. Retained results, external inputs, logs,
and reuse evidence remain. Active consumers reading results do not prevent
cleaning completed producer work. Empty grouping parents and unrecorded allocations
are left untouched; UUID-like directory names alone do not establish ownership.
Incidental scratch symlinks are unlinked without following their destinations.

Durable cleanup intent precedes deletion, and another `gwflow clean --delete` resumes
an interrupted eligible cleanup. Valid results remain reusable even if deletion
was interrupted. Once work is marked for removal, it cannot supply a later repair;
missing or changed results require fresh computation. Work cleanup therefore gives
up repair sources, while permitting new consumers to use retained results without
recreating completed producer work.

To remove work that default cleanup protects, select exact recorded attempt UUIDs
with repeatable `--attempt` options. Find the UUIDs and workspace/staging paths in
`gwflow clean` preview or the current attempt in `gwflow run --dry-run --details`:

```console
gwflow clean --attempt UUID
gwflow clean --delete --attempt UUID --attempt ANOTHER_UUID
```

This deliberately permits inactive failed, superseded, or repairable work to be
removed. A shared notice explains the loss of successful
intermediate progress, diagnostics stored inside work, and repair sources.
Failed work cannot continue after cleanup intent is recorded; its next computation
uses a fresh attempt and repeats successful intermediate steps too. Cleaning older
attempts leaves current results reusable. Cleaning repair sources can require
fresh computation if retained results are missing or damaged; cleanup itself does
not change those results.

Do not combine `--attempt` with positional Task selectors. Unknown selections
fail before deletion.
Explicit selection never overrides ownership or inactivity checks: active, queued,
or transferring work and unresolved submissions cause a nonzero refusal. Logs,
external inputs, retained results, and required bookkeeping survive. Interrupted
explicit cleanup resumes by repeating the same `--attempt` selection with
`--delete`, even if the attempt is no longer current.

For a failed Slurm Submission, both default and explicit cleanup consult the
admitting scheduler during preview and again after recording the particular
owned directory selected for removal. If the first directory of a new cleanup
becomes ineligible before removal, the command withdraws its intent and preserves
the workspace for Repair. The admitting-scheduler check also applies
when you select the local backend. If Slurm cannot verify the exact
Submission's terminal state, cleanup requires a recorded recovery for that
Submission. For the current attempt, use `gwflow recover TASK` after independently
confirming whole-Task inactivity. A later observation of queued or running work
still blocks deletion.

## Change tracking

Managed Tasks always track structure and computation commands. No configuration
is needed. A command edit requires a fresh whole-Task attempt, including after
cleanup or when successful partial work exists. Harmless command-text edits can
also cause recomputation. Existing activity, ownership, and consumer checks still
apply.

Explicit `use_spec_hashes=false` is rejected. Remove that setting in the workflow
directory before using managed commands:

```sh
gwflow config unset use_spec_hashes
```

Explicit true remains accepted. Ordinary workflows run through `gwf` retain its
separate command-tracking behavior.

File size and modification time checks do not detect changes preserving both,
and successful execution does not certify output contents. Resources, packages, hidden parameters, and the
software environment have no independent invalidation component. Package code,
tool versions or runtime environment changes can therefore leave a Task reusable
when its declared structure, tracked commands, selected image identity, and file
metadata stay unchanged.
Parameters matter only through those tracked effects. Use `gwflow run NAME --force`
(or `gwflow run --force` for all Tasks) when such an untracked change requires new
computation.

## Storage

Storage placement belongs to the pipeline; the same Task factory and named
output references work with different initial roots:

```python
gwf = Workflow(
    work_root="/scratch/project/work",
    results_root="/durable/project/results",
    results_staging_root="/durable/project/staging",
)
handle = gwf.task(hello_task(), alias="sample_a", result_dir="samples/a/report")
```

Roots default to `work/` and `results/` beneath the workflow directory. A Task's
results directory defaults to its name; `result_dir` supplies an optional relative
grouping path, and the factory's retained mappings supply filenames inside it.

The bookkeeping filesystem must support atomic, exclusive creation of symlink
names, stable inode identities and coherent directory listings across hosts.
A listing must include entries present for the entire scan, even if other
entries come and go. Each attempt record reader or writer creates a unique
temporary `.record-access-*` symlink before checking for other participants.
This requires write access even for inspection.
Readers can share access. A writer needs exclusive access for the entire
record update, compaction or restoration. Conflicting participants withdraw
and retry. The marker is removed before computation or a scheduler wait.

On some BeeGFS mounts a new symlink may briefly appear with an empty target.
The complete owner must become readable on the same inode and remain
unchanged until withdrawal. An empty target and “device or resource busy”
(`EBUSY`) share a limit of five retries per marker operation.
Delays are 2, 4, 8, 16 and 32 milliseconds, for at most
62 milliseconds of added sleep even when the two conditions alternate.
Only the affected operation repeats. These retries never repeat computation
or a record update.

Creation repeats exclusively at the same name. An existing entry leaves
ownership uncertain and stops access. Inspection checks the symlink without
following it. It keeps the first observed inode and owner across retries and
rejects malformed nonempty owners immediately. Each removal attempt verifies
the marker's identity and owner again. A peer can withdraw during
inspection. An empty target alone does not establish withdrawal.

Losing the caller's marker before removal stops access. On BeeGFS the
removal itself can report `EBUSY` after the name has disappeared. Only
after verifying the owner and inode and attempting that removal does
gwflow accept withdrawal when both a lookup without following symlinks
and a fresh directory listing confirm the unique name is absent.
If the name remains, the usual retry limit and identity checks apply.

When opening `record-state.json` for reading after a successful `stat`,
gwflow retries a missing-file error (`ENOENT`) on the open alone, using
the same five delays. The opened file must match the original identity
and metadata. A missing initial entry, a replacement or a persistent
failure still stops access.

If contention persists, retry the workflow after it clears. For a repeatedly
empty target, a malformed nonempty owner, a changed marker or other I/O
errors, check the shared filesystem and concurrent access before retrying.
Treat any marker left behind as an interrupted session.

The marker carries no Task evidence. In individual storage, the writer
advances the revision before publishing a record. An interruption can
leave an unused revision. In compacted storage, one atomic replacement
publishes the updated collection and revision together. Compaction makes
the embedded collection authoritative before deleting individual records.
Restoration returns authority to the individual records only after the
complete set is durable. A retry uses the current authority, including
any late submission acknowledgements.

After an interruption, a retry can clear a marker when the process has
disappeared from the same Linux boot and PID namespace, or when Slurm
confirms a terminal state for the exact remote job ID and Submission name.
Elapsed time alone never authorizes removal. If gwflow reports that access
is still held, check the reported host, process and job. Retry after the
holder exits or scheduler visibility returns. If the owner can no longer
be queried, stop all access to the workflow and independently confirm that
the owner and all jobs have stopped before removing only the reported
orphaned marker. Preserve `records.lock` and `record-state.json`.

The default transfer staging is `.gwf/gwflow/staging/` when bookkeeping and
results share a filesystem. Otherwise configure staging explicitly on the
results filesystem, outside results and work. Invalid placement fails before
initialization. Retained files are copied across filesystems, then the complete
staged directory is renamed into results on the same filesystem. Source work
files remain intact. Transfer preserves modification times where supported and
records actual destination metadata separately, including filesystem precision
differences or unsupported timestamp preservation. Results contain only retained
files and their grouping directories inside each Task's results directory.

The configured roots are trusted storage locations reserved for gwflow's managed
work and results. Keep them pointed at the intended shared storage: gwflow does
not authenticate the filesystem behind a path or detect replacement of a root
directory. It creates no root marker files or folders. Recovery records remain
under `.gwf`; directory checks within each operation still reject symlink
traversal and changes during rename or removal.

Durable directory identities use only inode numbers within these trusted
locations. Worker and frontend device numbers may differ on shared storage such
as BeeGFS; same-host filesystem-placement and rename/removal checks still use
device numbers. The older device-plus-inode record representation is unsupported
and cannot authorize Reuse, submission, mutation, or cleanup. This supersedes the
older-record compatibility guarantee in v0.4.0; its published validation record
describes that release, not current compatibility. Use the
[compatibility guidance](#compatibility) for incompatible runs.

Equivalent resolved root spellings and root aliases are accepted. After initial
use, changing recorded roots or an existing Task's `result_dir` is rejected;
storage is not relocated or adopted. Newly added Tasks can choose new valid
directories under the recorded roots.

Work, results, and bookkeeping roots must be disjoint. Configured storage must
be visible to jobs and support coherent record visibility and atomic directory
rename on the relevant filesystem. Existing unowned destinations, changed
recorded locations, malformed records, and symlink traversal are rejected.
Records are atomically published with file and directory synchronization where
supported; these guarantees are not universal power-loss certification.

### Result directory ownership

On a shared filesystem, reserve a disjoint tree of retained results for each
independent managed store. Stores are independent when they have separate
managed bookkeeping. Multiple workflow entry files can use the same store
when they use the same `.gwf/gwflow/` bookkeeping under the workflow's
working directory.

For example, set `results_root` to `/durable/project/results/alpha` for one
store and `/durable/project/results/beta` for the other. With these sibling
roots, both stores can assign a Task `result_dir="batch"` and each owns its
own `batch` directory.

Operators must prevent equal or nested Task destinations across stores.
gwflow checks only the Tasks declared or recorded in its own store. For
example, if two stores use the same results root, one can publish to `batch`
and the other to `batch/sample`. Forcing the Task that owns `batch` removes
its previous directory, including the other Task's retained results. If the
other Task's work has already been cleaned, it needs fresh computation to
restore those results. See the [operating guide's force procedure](operating.md#command-changes-and-untracked-changes).

Within one store, Tasks can share a grouping parent such as `samples/` when
their destinations are disjoint, for example `samples/a` and `samples/b`.
A recorded Task keeps ownership of its directory after cleanup and when
omitted from the workflow. Preview and execution reject another Task claiming
the same directory, an ancestor, or a descendant before changing retained
results or selecting a new attempt.

## Compatibility

The baseline for forward upgrades within 1.x is v1.0.0. The public authoring
API and CLI remain supported. An unchanged workflow can reuse completed Tasks
with valid records and retained outputs after cleanup of internal intermediates.
Valid inactive partial attempts retain successful computation through retries,
Repair, and interrupted result installation. An upgrade alone requires neither
recomputation nor manual record conversion. See [ADR 0010](adr/0010-preserve-public-interfaces-and-completed-work-through-1-x.md).

Before switching versions, finish or cancel every affected queued or running
computation and lifecycle job. Use scheduler or worker observations to make sure
that every affected job is inactive. This check also applies after a cancellation
request. Follow the
[upgrade procedure](operating.md#upgrade-with-all-jobs-inactive) for commands
and unresolved submissions. Live upgrades, mixed-version frontends and workers,
downgrades, and storage relocation fall outside the contract.

Each pre-1.0 release supports its own documented authoring interface and durable
record format. Its historical compatibility results apply to the versions tested.
Current CI compares the candidate against the pinned stable releases in independent
environments. See the [compatibility evidence](validation/compatibility/README.md).

Factories must use the managed API. Unsupported factories and records have
no automatic conversion, migration, or adoption path.
Initialized storage cannot be relocated. Ordinary authored top-level targets are
not supported in a managed Workflow. Genuinely incompatible future record changes
use the existing record kind/schema checks; the CLI redesign does not change them.

The gwf 3 cutover does not migrate earlier workflow state. When moving from
gwf 2, start new runs in separate workflow and storage locations.
The supported local integration adapts existing managed behavior. It does not
add upstream's optional target-isolation or selective-output controls.

Use the matching old release for supported inspection or cleanup of old runs. When
records are incompatible, start fresh runs in separate workflow and storage
locations. Keep bookkeeping with its work and retained results; deleting
bookkeeping alone does not make existing results adoptable.

The obsolete `Task(working_dir=...)` argument is no longer accepted, including
`working_dir=None`. Remove it from Task factories: host and container computation
execute in private managed work. `Workflow(working_dir=...)` remains available for
workflow-relative path resolution; it does not select a computation working
directory. Managed temporary directories and the `managed_tmpdir` opt-out are
unchanged.

## Development and historical records

See the [validation guide](validation/README.md) for current installed-package,
container, and backend checks and the historical evidence index. The
[release guide](releasing.md) covers artifact validation and publication;
[release notes by version](releases/) describe published changes and their
validation.
