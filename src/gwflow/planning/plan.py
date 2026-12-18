"""A read-only execution plan and its per-Task observations."""

from dataclasses import dataclass, field

from gwflow.attempts.store import Store


@dataclass
class TaskObservation:
    name: str
    action: str
    reason: str
    structure: dict
    commands: dict
    attempt: dict | None = None
    work_present: bool = False
    submissions: dict = field(default_factory=dict)
    superseded_submissions: list = field(default_factory=list)
    replacement_submissions: list = field(default_factory=list)
    pending: list = field(default_factory=list)
    retry: list = field(default_factory=list)
    consumers: dict = field(default_factory=dict)
    removal: dict | None = None
    compare_by_logical_identity: bool = False
    results_awaiting_settlement: bool = False
    # Presentation facts survive a later submission gate without changing the plan.
    observations_available: bool = False
    restart_required: bool = False
    repeated_jobs: set[str] = field(default_factory=set)
    deferred_by: str | None = None
    output_demand: str | None = None
    input_changes: dict = field(default_factory=dict)
    reason_details: list[str] | None = None
    reason_code: str = "no_attempt"

    def preserve_refresh_reason(self, prior):
        """Replacing a requested input must not hide why this reader needed to run."""
        if (prior and prior.action == self.action == "fresh"
                and self.reason_code == "upstream_attempt_changed"):
            self.reason = prior.reason
            self.reason_code = prior.reason_code
            self.reason_details = prior.reason_details
            self.input_changes = prior.input_changes
            self.output_demand = prior.output_demand


@dataclass
class Plan:
    store: Store
    tasks: list[TaskObservation]

    @property
    def blocked(self):
        return [task for task in self.tasks if task.action == "blocked"]
