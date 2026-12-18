# Use explicit force for untracked computation changes

For v0.8.0, users request fresh computation with `gwflow run TASK --force` when
package, tool, parameter, or environment changes have no effect on tracked
declarations, commands, image dependencies, or file observations. Do not add a
Task Reuse key: the existing explicit operation keeps the authoring API smaller,
accepting that operators must identify and force affected Tasks after untracked
changes. Command tracking remains mandatory as decided in
[ADR 0011](0011-track-command-changes-by-default.md).

`gwflow clean TASK --delete` removes eligible disposable work while preserving
public results and Reuse evidence.

The [composite cleanup preview](0007-give-managed-workflows-a-dedicated-cli.md)
extends eligibility only to Internal Retained outputs. A retained file can
serve a sibling without becoming a permanent Workflow result. Follow all
aliases outward. Any route to the Workflow protects the file, including
every ordinary top-level result. Otherwise require successful Completion of
the first enclosing composite that keeps it internal, with the current
mapping, exact child attempts and checked installation. The owner and every
recorded reader must be inactive. Preview grants no deletion authority.

Completed readers permit cleanup of the Internal Retained outputs they used.
The admitting scheduler must confirm inactivity, including earlier
Submissions and readers omitted from the Workflow. A reader that can still
retry must have finished successfully. Explicit deletion records intent
per file, rechecks eligibility and verifies removal against the exact
installation.

Only a confirmed removal preserves Reuse with the file absent. When
checking a completed reader, compare its Input baseline with the installed
metadata for that output of the bound producer attempt. Apply this check
throughout the dependency graph on both the frontend and workers. A new
read still requires the file. The cleanup record stays with the installation
when the Task is replaced. Work cleanup alone never explains an absent
Retained output.

Restore cleaned outputs on demand from computation, retry or exposure
to the Workflow. Selecting a completed child or validating a completed
reader alone creates no demand. Use same-attempt Repair when checked
work survives for the entire set. Otherwise plan a fresh attempt and
follow its required inputs upstream. Reassess the affected readers and
enclosing composites within the Execution scope, including readers of
other names for the same installation. Outside that scope, a reader
recognizes the replacement when next selected.

Demand for several files from one producer requires one restoration of its
whole set. An unconsumed diagnostic can therefore return alongside two files
that a reader needs. The earlier cleanup applies only to the old installation.
Marking work for disposal rules out Repair even if some bytes remain.

Force retains its activity and ownership checks, removes the selected Task's
previous results before replacement submission, and does not automatically select
downstream consumers. Consumers recognize a changed producer attempt when later
considered for execution. Package versions do not independently invalidate Reuse,
consistent with [ADR 0006](0006-keep-factory-provenance-separate-from-reuse.md).

An untracked change can affect a whole composite or a single child. Under
[ADR 0007](0007-give-managed-workflows-a-dedicated-cli.md), forcing a composite
starts fresh attempts throughout its subtree. Forcing an ordinary child alone
leaves enclosing Completion to a later selection, which checks the new child
attempt even if its output is identical. Only ordinary Tasks own installed
results. Force previews their proposed removals and rechecks inputs, ownership
and activity, including recorded readers, before replacement. The composite's
shared directory prefix always stays in place.
