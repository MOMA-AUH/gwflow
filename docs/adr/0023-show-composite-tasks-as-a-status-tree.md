# Show Composite Tasks as a status tree

The [accepted status design](https://github.com/MOMA-AUH/gwflow/issues/586)
revises the human-readable selection rules in
[ADR 0007](0007-give-managed-workflows-a-dedicated-cli.md) and the entry views
in [ADR 0014](0014-make-terminal-status-interactive-by-default.md). A Composite
Task owns only preparation and completion jobs. Showing those two jobs alone
hides its children's work. A tree lets an operator find the children, see
progress across the whole branch and follow a failure back to its origin.

## Selection and entry views

Use the tree by default whenever the workflow declares a Composite Task,
even if the selection includes only ordinary Tasks. Apply the same rule to
the terminal browser, formatted static reports, plain text and redirected
output. Ordinary-only workflows keep their grouped overview, flat Task rows
with selectors and expanded jobs with `--details`. Allow either `--tree` or
`--grouped` to override the initial view. With `--grouped --details`, retain
the shortcut to flat Task rows with jobs.

In human-readable status, include the descendants of every matched Composite
Task. Take the union of exact and pattern matches by Qualified Task name.
Selecting Market and Market/Baskets/A includes A once. Selecting A alone by
its full name reveals the path through Market and Baskets as context. These
ancestors add no selected Tasks or jobs. Keep required dependency checks
without inspecting unrelated siblings.

Preserve [ADR 0016](0016-limit-initial-json-output-to-status.md) for scripts.
JSON selects direct matches only, in the existing flat order. Selecting Market
returns Market with its own progress and, when requested, its own jobs. Reject
either presentation option with `--json` as a structured usage error. Preserve
the [1.x compatibility contract](0010-preserve-public-interfaces-and-completed-work-through-1-x.md).
This decision changes no execution, scheduling, persistence, lifecycle,
Reuse or other command behavior.

## Composition and progress

Follow child membership for parentage. Keep each subtree together, order
siblings by dependency and break ties in declaration order. Group two or more
selected siblings that share a Task implementation and effective name prefix,
including repeated composites. Keep instances separate when a group would
violate dependency order. Show singletons directly. Distinguish groups from
Tasks because only Tasks own jobs. The grouped overview compares instances
across parents within the same selection.

[Issue #661](https://github.com/MOMA-AUH/gwflow/issues/661) replaces the
lifecycle-inclusive Subtree progress and the separate own-job fraction in
human-readable status. Show **Targets completed** on Composite Task rows and
in their details. Live wait uses the same counts. Preserve each Lifecycle
job's state in status details and each Task's own job counts in JSON under
[ADR 0016](0016-limit-initial-json-output-to-status.md).

Count each current computation target once, following child membership at
every depth. A nested branch at `2/3` and an ordinary child at `1/2` give
`3/5`. If the child's progress is unknown, show `?/5` with the unknown
indicator and give its Qualified Task name and reason in details. A branch
without targets contributes zero and shows a dash without a bar. Keep Task
state independent of these counts.

Form groups and compute totals before search and state filters. Count
overlapping selections and subtrees once. Keep the reusable instance fraction
separate from the target fraction.

## Browsing and diagnosis

Start the browser with top-level branches collapsed, revealing explicit
matches and filtered paths. Use local names in rows and Qualified Task names
in details and commands. Bound indentation to preserve nesting cues, state
and progress down to 40 columns by 12 rows. Static trees expand every level
with connectors and full names. Plain reports use ASCII connectors. With
`--details`, expand branches and jobs, placing preparation before children
and completion after them.

Right and Left expand or collapse a branch, or move to the first child or
parent. Space toggles a branch. Use `e` and `c` to expand and collapse all
without changing job visibility. Enter opens Task details or toggles a sibling
group. Esc goes back. Keep job details, history and logs accessible. Use
`g` for the grouped overview and `?` for contextual keyboard guidance.

Keep the observed states and their causes separate from readable explanations.
Count failed, blocked and canceled descendants once per affected Task on
collapsed branches. If A fails, Baskets and Market may inherit that failure.
Count one failure for A, a separate blockage for a downstream reader and any
independent parent lifecycle failure. Pressing `p` reveals and cycles through
originating problems within the selection and filters. Explain how to clear
filters that hide problems.

Inspect once per snapshot. Navigation, search and filtering project the
captured observations onto visible rows without scheduler queries. Keep
ancestors as context and restore the previous expansion when filters clear.
Manual refresh with `r` retains filters, expansion, focus and scroll position
where possible.
