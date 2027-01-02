# gwflow

gwflow extends gwf with tasks that can be reused after their internal intermediate files have been removed.

## Language

**Task**:
A reusable unit of work with a defined boundary of External inputs and named Retained outputs. A Task can be ordinary or composite.

**Ordinary Task**:
A Task that defines computation targets and owns its installed Retained outputs.

**Composite Task**:
A Task that registers ordinary or composite children and connects them through their named Retained outputs. It can expose outputs of immediate children under public names. It has no computation targets or installed results of its own.

**Task attempt**:
A distinct instance of a Task's lifecycle, encompassing preparation, computation, and Completion. Retries and Repair can preserve the same attempt identity.

**Execution scope**:
The set of whole Tasks considered for execution by a run, including selected Tasks and their required upstream dependencies.

**Task selector**:
A Qualified Task name or case-sensitive pattern matched against whole Qualified Task names. A wildcard can span multiple levels.

**Selected Tasks**:
The Tasks chosen for a command, before any required upstream dependencies are included. For `run --force` and human-readable `status`, selecting a Composite Task also selects all its descendants. JSON status selects only direct matches.

**Task name**:
The local name of a Task instance uses its Task alias or factory name, with an Instance key appended when supplied. Local names are unique among siblings.

**Qualified Task name**:
The enclosing Task names and the local name joined by slashes, for example `Pair/Inner/Left`. A top-level Task keeps its local name. This name identifies one instance in the Workflow independently of registration order, factory module and result paths. It is distinct from Public job names and Submission names.

**Instance key**:
An optional author-supplied value distinguishing Task instances under the same name prefix, stable across runs and independent of declaration order.

**Task implementation**:
A reusable definition of the work used to construct Task instances. Distinct implementations remain distinct even when they share a short name.

**Task alias**:
An author-supplied name for a particular use of a Task implementation, used as its Task-name prefix and status-group label. Different aliases do not create different Task implementations.

**Task version**:
A release identifier for a task implementation, independent of the main pipeline's release. It is distinct from the name of an individual task instance.

**Pipeline version**:
A release of the orchestration that selects task implementations and connects their instances.

**Local target name**:
A name identifying one target within its owning task. Different task instances may use the same local target names.

**Public job name**:
A workflow-wide name identifying one computation target or lifecycle job, independent of the particular Task attempt or retry.

**Submission name**:
A name identifying one specific submission of a computation target or lifecycle job, including when its logs are accessed historically.

**Computation target**:
An author-declared gwf target within a Task that performs part of its computation.

**Lifecycle job**:
A job introduced by gwflow to prepare a Task for computation or bring it to Completion. Preparation and completion jobs are distinct from the Task's computation targets.

**Cancellation**:
A request to stop a Task's admitted computation and lifecycle jobs, preserving valid completed work and retained outputs without imposing a persistent pause. The request alone does not establish job inactivity.

**Task progress**:
In human-readable status and live wait, the number of valid completed computation targets relative to the current total. A fresh attempt starts at zero. Retries and Repair retain valid computation. Lifecycle jobs have individual states but do not count toward this fraction. JSON status retains its separate count of each Task's own current jobs, including Lifecycle jobs.

**Subtree progress**:
The sum of Task progress across a branch of the Task hierarchy. A Composite Task shows this sum for all its descendants. Count each computation target once before filtering. Any unknown contribution makes the completed count unknown while preserving the total. A branch without targets has no fraction. Progress does not establish Completion or Reuse.

**Task state**:
The primary condition of a Task, summarizing its lifecycle, blockers, and job observations. Blockage, failure, and cancellation take precedence in that order over ongoing work.

**Next action**:
The decision about how a Task will be handled within an Execution scope, together with its reason. It describes what is planned rather than the Task's current state.

**External input**:
A file supplied from outside a task, declared as data by its author or implied by a target's image selection. This includes another task's retained output.

**Logical input**:
A Task-scoped, named input for which the workflow supplies a logical identity and a selected physical representation.

**Logical identity**:
The author-supplied value identifying the data that a logical input represents after decoding.

**Physical representation**:
The named external files and metadata that tell a workflow how to obtain the data of a logical input.

**Input descriptor**:
An attempt-owned description of a selected logical input that gives a consuming target its identity, representation metadata, and usable paths for its named files.

**Input baseline**:
The external-input state accepted at task preparation, against which later input observations are compared.

**Image dependency**:
An external input selected as a target's container image, required for meaningful inspection of its owning Task as well as container execution, even when that Task can otherwise be reused.

**Image reference**:
A declaration identifying an image dependency by a local SIF pathname, a Docker/OCI image in a registry, or a native SIF in a registry.

**Image cache**:
A collection of acquired image dependencies shared across one user's workflows.

**Retained output**:
A named file kept by its ordinary producer after successful computation. Other Tasks can depend on it. A Composite Task can expose a child's Retained output under a different name while the producer keeps ownership of the same installed file.

**Internal Retained output**:
A child's Retained output whose chain of exposures stops at an enclosing Composite Task. For example, Inner may expose Left's file to Pair for Join to read while Pair keeps it internal. The file crosses a Task boundary and remains subject to producer ownership and attempt checks.

**Internal intermediate**:
A file used only within an ordinary Task that need not be retained after successful completion. It cannot supply a dependency of another Task. Its absence alone must not invalidate an otherwise reusable Task.

**Reuse**:
Accepting a completed Task without repeating computation while its tracked definition, inputs, producer attempts, and retained outputs remain valid. Reuse survives removal of internal intermediates. Confirmed cleanup of an Internal Retained output preserves Reuse of that installation and its completed readers.

**Repair**:
Restoring an ordinary Task's entire Retained output set from valid checked work on the same Task attempt. Repair can recover damage or supply a cleaned file to a new reader. Marking the work for removal gives up this option.

**Deferral**:
Postponing further handling of a Task until upstream retained outputs have been recovered and its external-input state can be reassessed. Proceeding requires a later workflow invocation.

**Completion**:
The checked finished state of a Task attempt. An ordinary Task requires successful computation and installation of its complete retained-output set for the accepted inputs. A Composite Task checks its declared inputs, composition, public mappings and the exact successful child attempts, including required record compaction. Completion does not certify scientific output correctness.

**Completion record**:
Durable evidence of a Task attempt's checked Completion, retained so later Reuse can ignore removed internal intermediates. It does not certify scientific output correctness.

**Record compaction**:
Consolidation of a Task attempt's durable evidence to reduce its retained metadata footprint without discarding evidence. Successful record compaction is required for completion-job success, but does not itself establish Completion.

**File freshness**:
The existence-and-modification-time relationship between a target's inputs and outputs under gwf's rules. Freshness alone does not establish successful execution or a managed task's eligibility for Reuse.
