# Preserve public interfaces and recoverable work throughout 1.x

The maintainer retargeted the release work to v0.8.0 on 2026-10-18.
That release followed the [pre-1.0 policy](0001-pre-1-0-development.md).
The published v1.0.0 release establishes the stable baseline for the guarantee
below. The [compatibility guide](../validation/compatibility/README.md) records
how CI exercises it.

Starting with v1.0.0, gwflow preserves its public authoring API and CLI and
supports completed Task records across forward upgrades within 1.x: an unchanged
workflow can still load and reuse valid retained results after its internal
intermediates have been cleaned, without upgrade-induced recomputation or manual
record conversion. This accepts compatibility constraints on future changes
because preserving completed work is central to gwflow's value; v1.0.0 is the
baseline, without a promise to support every pre-1.0 record format, consistent
with [ADR 0001](0001-pre-1-0-development.md).

An ordinary Task cleaned by an earlier release keeps its Retained outputs.
Its work cleanup record never substitutes for the per-file removal evidence
required by [composite cleanup](0012-use-explicit-force-for-untracked-changes.md).
Losing an installed file after work disposal still requires fresh computation.

When all jobs are confirmed inactive before an upgrade, this guarantee also
covers valid incomplete Task attempts: retries preserve successful computation,
and interrupted result installation can recover without repeating valid
computation. An upgrade alone must not require a fresh attempt or manual record
conversion. This extends compatibility validation to incomplete attempts because
their valid partial work can also be expensive to reproduce.

Upgrades require all jobs of the affected workflows, including queued computation
and lifecycle jobs, to be confirmed inactive before changing their environment.
Users must finish or cancel those jobs and confirm they have stopped; a
cancellation request alone does not establish inactivity. Live upgrades and
mixed-version frontend/worker operation are outside the supported contract,
avoiding concurrent execution and record writes by different gwflow versions.
