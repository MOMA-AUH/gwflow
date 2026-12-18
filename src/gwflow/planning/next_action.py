"""Decide a Task's next action from its declaration and observed attempt."""

from gwf.backends import BackendStatus
from gwf.exceptions import WorkflowError

from gwflow.attempts import records as attempt_records
from gwflow.attempts import output_cleanup, result_recovery, submission_records
from gwflow.authoring.dependency_graph import (
    is_composite,
    ordered_targets,
    predecessors,
    producer_names,
    target_dependencies,
)
from gwflow.authoring.names import is_child_name
from gwflow.authoring.workflow import lifecycle_jobs
from gwflow.inputs import external_files, logical
from gwflow.inspection.errors import InspectionBlocker
from gwflow.storage import owned_files
from gwflow.submissions import activity_checks
from gwflow.submissions import observations as job_observations


@attempt_records.observing
def tracked_commands_match(store, attempt, commands):
    if not attempt["command_tracking"] or commands != attempt["commands"]:
        return False
    for local, command in commands.items():
        try:
            execution = store.execution(attempt, local)
        except WorkflowError:
            return False
        if not execution["command_tracking"] or execution["command"] != command:
            return False
    return True


def definition_change(store, observation, observations_by_name, *, force_option, initializing):
    attempt = observation.attempt
    if force_option:
        return "definition_requires_refresh", f"requested {force_option}"
    recorded = attempt["structure"]
    selected = observation.structure.get("logical_inputs", {})
    frozen = recorded.get("logical_inputs", {})
    if selected or frozen:
        reason = logical.selection_change(selected, frozen,
                                                 compare_by_identity=observation.compare_by_logical_identity)
        if reason:
            return "definition_requires_refresh", reason
        recorded = {**recorded, "logical_inputs": selected}
    if observation.structure != recorded:
        labels = {"inputs": "external inputs", "targets": "target membership or file declarations",
                  "retained": "retained mappings", "children": "child membership",
                  "exposed_producers": "exposed producers"}
        changed = [label for key, label in labels.items() if observation.structure.get(key) != recorded.get(key)]
        return "definition_requires_refresh", "changed declared structure: " + ", ".join(changed)
    for producer in producer_names(observation.structure):
        upstream = observations_by_name[producer]
        expected = attempt["producers"].get(producer)
        if (upstream.action == "fresh" or upstream.attempt is None
                or upstream.action == "deferred" and upstream.restart_required):
            return "upstream_attempt_changed", f"producer {producer} will start a fresh attempt; expected producer attempt was {expected}"
        if upstream.attempt["attempt"] != expected:
            return "upstream_attempt_changed", f"producer {producer} attempt changed: expected {expected}, current {upstream.attempt['attempt']}"
    changed = [local for local, command in observation.commands.items() if command != attempt["commands"][local]]
    if changed:
        return "definition_requires_refresh", "changed commands: " + ", ".join(changed)
    if not attempt["command_tracking"]:
        return "definition_requires_refresh", "command tracking required; previous commands were not tracked"
    if not initializing and not tracked_commands_match(store, attempt, observation.commands):
        return "definition_requires_refresh", "selected execution commands differ or lack a tracked baseline"
    return None


@attempt_records.observing
def retry_targets(store, attempt, jobs):
    replaced = set()
    for local in ordered_targets(attempt["structure"]):
        if jobs[local].state in ("failed", "cancelled"):
            replaced.add(local)
        elif jobs[local].state == "complete":
            try:
                store.checked_target(attempt, local)
            except (WorkflowError, OSError):
                replaced.add(local)
        if replaced.intersection(target_dependencies(attempt["structure"], local)):
            replaced.add(local)
    return [local for local in ordered_targets(attempt["structure"]) if local in replaced]


def retry_observation(store, observation, jobs):
    attempt = observation.attempt
    # An active finisher can complete from checked results after unrelated
    # computation intermediates have disappeared.
    if jobs["gwflow_complete"].state == "active" and logical_sources_optional(store, observation):
        return False
    replaced = retry_targets(store, attempt, jobs)
    if not replaced:
        return False
    observation.repeated_jobs.update([*replaced, "gwflow_complete"])
    store.check_inputs(attempt)
    if not observation.work_present:
        raise WorkflowError("Missing attempt workspace requires a fresh attempt")
    if any(store.exists(attempt, filename) for filename in ("manifest.json", "installed.json", "completion.json")):
        raise WorkflowError("Existing results finishing evidence requires recovery before computation retry")
    activity_checks.require_retry_inactive(jobs, replaced)
    observation.retry = replaced
    observation.pending = [local for local in ordered_targets(attempt["structure"])
                           if local in replaced or jobs[local].state == "pending"]
    observation.action, observation.reason = "retry", "retry target executions: " + ", ".join(replaced)
    observation.reason_code = "jobs_require_retry"
    if jobs["gwflow_complete"].state == "active":
        observation.reason += "; finishing deferred until its previous queued submission settles; run again afterward"
    else:
        observation.pending.append("gwflow_complete")
    return True


def pending_submissions(attempt, jobs):
    pending = [local for local, item in jobs.items() if item.state == "pending"]
    finishing = jobs["gwflow_complete"]
    # A rejected retry of composite preparation leaves the previous cancelled
    # finisher selected. Both jobs must be admitted against the new submission.
    if (finishing.state in ("failed", "cancelled") and finishing.intent is not None
            and (not submission_records.dependencies_current(attempt, finishing.intent)
                 or is_composite(attempt["structure"]) and "gwflow_prepare" in pending)):
        pending.append("gwflow_complete")
    return pending


def fresh_observation(store, observation, reason, *, code="prior_work_unusable", details=None):
    observation.restart_required = True
    active = [item.submission for item in observation.submissions.values() if item.state in ("active", "uncertain")]
    if active:
        blocker = ("submission_unresolved" if any(item.state == "uncertain" for item in observation.submissions.values())
                   else "activity_conflict")
        raise InspectionBlocker(blocker, "Unresolved or active work blocks replacement: " + ", ".join(active) + f" ({reason})")
    external_files.check_fresh_inputs(observation.structure, store.locations)
    observation.removal = store.result_removal(observation.attempt) if observation.attempt else None
    observation.action, observation.reason = "fresh", reason + "; fresh attempt required"
    observation.reason_code = code
    observation.reason_details = [reason] if details is None else details
    if observation.removal is not None:
        observation.reason += f"; remove previous results at {store.result_dir(observation.attempt)} before submission"
    observation.pending = lifecycle_jobs(ordered_targets(observation.structure))


def logical_sources_optional(store, observation):
    return (observation.compare_by_logical_identity
            or bool(observation.attempt["structure"].get("logical_inputs"))
            and result_recovery.has_checked_installation(store, observation.attempt))


def input_metadata_changes(store, observation):
    attempt = observation.attempt
    if not observation.compare_by_logical_identity and not store.exists(attempt, "inputs.json"):
        external_files.check_representation_files(observation.structure, store.locations)
        return []
    baseline = store.input_baseline(attempt)
    try:
        observed = store.observe_inputs(attempt, include_logical=not logical_sources_optional(store, observation),
                                        allow_cleaned=True)
    except WorkflowError as error:
        raise InspectionBlocker("input_unavailable", f"Inputs unavailable; a fresh attempt requires valid inputs: {error}") from error
    changes = []
    for path, metadata in observed.items():
        previous = baseline["inputs"][path]
        fields = [f"{key}: {previous[key]!r} -> {value!r}" for key, value in metadata.items() if previous[key] != value]
        if fields:
            changes.append(f"{path} ({', '.join(fields)})")
            observation.input_changes[path] = {"previous": previous, "current": metadata}
    return changes


def recover_transfer(store, observation, jobs):
    try:
        recovery = result_recovery.inspect(store, observation.attempt)
    except result_recovery.InvalidSources:
        attempt = observation.attempt
        if (observation.work_present and store.repair_intent(attempt) is None
                and not any(store.exists(attempt, filename)
                            for filename in ("manifest.json", "installed.json", "completion.json"))
                and retry_observation(store, observation, jobs)):
            return
        fresh_observation(store, observation, "transfer sources cannot be recovered")
        return
    observation.action, observation.reason = "transfer", recovery.reason
    observation.reason_code = "completion_pending"
    observation.removal = recovery.removal
    observation.repeated_jobs.add("gwflow_complete")
    observation.pending = ["gwflow_complete"]


def completed_observation(store, observation):
    try:
        completed = store.completed(observation.attempt)
    except (WorkflowError, OSError):
        completed = False
    if completed:
        finishing = observation.submissions["gwflow_complete"]
        if (not store.compaction_succeeded(observation.attempt)
                or finishing.state in ("failed", "cancelled")):
            observation.action = "compact"
            observation.reason = "record compaction unfinished; retry completion only with gwflow run"
            observation.reason_code = "completion_pending"
            observation.repeated_jobs.add("gwflow_complete")
            observation.pending = ["gwflow_complete"]
            return
        observation.action, observation.reason = "reuse", "checked completion and retained metadata match"
        observation.reason_code = "results_valid"
        return
    if is_composite(observation.structure):
        fresh_observation(store, observation, "invalid composite Completion evidence")
        return
    recover_outputs(store, observation)


def recover_outputs(store, observation, demand=None):
    retained_changes = store.retained_changes(observation.attempt)
    if demand:
        observation.output_demand = demand
        retained_changes.insert(0, demand)
    if store.cleanup_record(observation.attempt) is not None:
        # A discarded baseline can explain a change when still readable, but
        # cannot be required to start fresh after explicit cleanup.
        try:
            changes = input_metadata_changes(store, observation)
        except (WorkflowError, OSError):
            changes = []
        reason = ("input metadata changed: " + "; ".join(changes) if changes else
                  "work marked for cleanup")
        fresh_observation(store, observation, "; ".join([reason, *retained_changes]),
                          code="inputs_changed" if changes else "prior_work_unusable",
                          details=retained_changes if changes else None)
        return
    try:
        repair = result_recovery.inspect_repair(store, observation.attempt)
    except result_recovery.InvalidSources:
        fresh_observation(store, observation, "; ".join(["retained repair sources are unavailable or invalid", *retained_changes]))
        return
    condition = "cleaned" if demand else "damaged"
    observation.action = "repair"
    observation.reason = f"restore {condition} retained results from checked work under the same attempt"
    observation.reason_code = "results_need_repair"
    observation.removal = repair.removal
    observation.repeated_jobs.add("gwflow_complete")
    if retained_changes:
        observation.reason += "; " + "; ".join(retained_changes)
    observation.pending = ["gwflow_complete"]


def can_compare_by_logical_identity(store, observation):
    if not observation.structure.get("logical_inputs"):
        return False
    try:
        store.input_baseline(observation.attempt)
        return (store.completion_manifest(observation.attempt) is not None
                or store.repair_intent(observation.attempt) is not None)
    except (WorkflowError, OSError):
        return False


def repairing_outputs(store, observation):
    if observation.action == "repair":
        return True
    attempt = observation.attempt
    if observation.action in ("transfer", "compact"):
        return store.repair_intent(attempt) is not None
    return (observation.action == "active" and store.repair_intent(attempt) is not None
            and not store.compaction_succeeded(attempt))


def awaiting_producer_metadata(store, observation):
    if observation.results_awaiting_settlement:
        return False
    return observation.action in ("blocked", "transfer", "compact") or repairing_outputs(store, observation)


def defer_observation(observation, producer):
    observation.action = "deferred"
    observation.deferred_by = producer.deferred_by or producer.name
    observation.reason = "producer results need recovery; a later invocation must replan input validity after restored metadata is available"
    observation.reason_code = "upstream_recovery_pending"


def require_cleaned_outputs(store, observation, producers, demands):
    """Resolve actual reads and public exposures to the ordinary installation."""
    references = []
    if observation.pending and observation.action not in ("compact", "repair", "transfer"):
        references.extend(value for value in observation.structure["inputs"] if isinstance(value, dict))
    if not is_child_name(observation.name) and is_composite(observation.structure):
        references.extend(observation.structure["retained"].values())
    for reference in references:
        while is_composite((producer := producers[reference["task"]]).structure):
            reference = producer.structure["retained"][reference["output"]]
        if not is_child_name(producer.name) or producer.action not in ("reuse", "active", "compact"):
            continue
        path = producer.structure["retained"][reference["output"]]["path"]
        attempt = producer.attempt
        if not store.exists(attempt, "output-cleanup.json"):
            continue
        cleanup = output_cleanup.InstallationCleanup(store, attempt, store.completion_manifest(attempt))
        if path in cleanup.removed():
            reason = f"{observation.name} needs cleaned output {producer.name}.{reference['output']}"
            if producer.action == "active":
                raise InspectionBlocker("activity_conflict", f"{reason} but its producer is active")
            demands.setdefault(producer.name, reason)


def choose_action(store, observation, observations_by_name, backend, ctx, *, force, check_retry_eligibility):
    """Evaluate the selected attempt in precedence order, reading inputs only when needed."""
    attempt = observation.attempt
    producers = [observations_by_name[name] for name in producer_names(observation.structure)]
    deferred = next((producer for producer in producers if producer.action == "deferred"), None)
    if attempt is None:
        if deferred:
            observation.observations_available = True
            defer_observation(observation, deferred)
        else:
            fresh_observation(store, observation, "no completed managed attempt", code="no_attempt")
        return

    initializing = _inspect_attempt(store, observation, backend, ctx, check_retry_eligibility)
    active = [item.submission for item in observation.submissions.values() if item.state == "active"]
    change = definition_change(store, observation, observations_by_name,
                               force_option="--force" if force else None, initializing=initializing)
    if change and not active and not deferred:
        # A definition change can itself have requested restoration. Preserve
        # the previous reader until the installation can be checked again.
        repair = next((producer for producer in producers
                       if is_child_name(producer.name) and repairing_outputs(store, producer)), None)
        if repair and store.exists(attempt, "inputs.json"):
            deferred = repair
    if deferred and not (change and active):
        observation.restart_required = change is not None
        defer_observation(observation, deferred)
    elif change:
        code, reason = change
        fresh_observation(store, observation, reason, code=code)
    elif initializing:
        external_files.check_fresh_inputs(observation.structure, store.locations)
        observation.restart_required = True
        observation.removal = store.result_removal(attempt)
        observation.action = "initialize"
        observation.reason = "resume selected initialization; remove previous results before submission"
        observation.reason_code = "initialization_incomplete"
        observation.pending = lifecycle_jobs(ordered_targets(observation.structure))
    else:
        _resume_attempt(store, observation, producers, active)


def _inspect_attempt(store, observation, backend, ctx, check_retry_eligibility):
    attempt = observation.attempt
    initializing = store.read(attempt, "ready.json", "ready") is None
    if initializing:
        store.initialization(attempt)
        if store.exists(attempt, "admissions"):
            raise WorkflowError("Task initialization is not ready but has submission evidence")
    observation.work_present = owned_files.exists(store.workspace(attempt))
    jobs = job_observations.observe_for_plan(store, attempt, backend, ctx,
                                      for_submission=check_retry_eligibility)
    observation.submissions = jobs
    observation.observations_available = True
    superseded = job_observations.superseded_activity(store, attempt, backend, ctx,
                                               for_submission=check_retry_eligibility)
    observation.superseded_submissions = superseded
    uncertain = [item.submission for item in jobs.values() if item.state == "uncertain"]
    # Wait also validates the observed attempt when unresolved jobs stop planning.
    observation.compare_by_logical_identity = can_compare_by_logical_identity(store, observation)
    if not check_retry_eligibility and (superseded or uncertain) and store.compaction_succeeded(attempt):
        # Active work takes precedence over judging retained results. Uncertainty
        # alone must not hide damage. Consumers still check their own inputs.
        active = any(item.state == "active" for item in (*jobs.values(), *superseded))
        if not active and not store.completed_results(attempt):
            raise WorkflowError("Completed results no longer match the recorded Completion")
        observation.results_awaiting_settlement = True
    _check_activity(superseded, uncertain)
    if check_retry_eligibility:
        selected = job_observations.backend_identity(backend, ctx.backend)
        activity_checks.require_compatible_activity(jobs, selected["name"])
    return initializing


def _check_activity(superseded, uncertain):
    if superseded:
        code = ("submission_unresolved" if any(item.state == "uncertain" for item in superseded)
                else "activity_conflict")
        raise InspectionBlocker(code, "Unresolved or active earlier submissions: " +
                                ", ".join(item.submission for item in superseded))
    if uncertain:
        raise InspectionBlocker("submission_unresolved", "unresolved submission: " + ", ".join(uncertain))


def _resume_attempt(store, observation, producers, active):
    attempt = observation.attempt
    jobs = observation.submissions
    recovering = None if active else next(
        (producer for producer in producers if awaiting_producer_metadata(store, producer)), None)
    if recovering and store.exists(attempt, "inputs.json"):
        defer_observation(observation, recovering)
    elif not active and store.cleanup_record(attempt) is not None and not observation.compare_by_logical_identity:
        completed_observation(store, observation)
    elif changes := input_metadata_changes(store, observation):
        fresh_observation(store, observation, "input metadata changed: " + "; ".join(changes),
                          code="inputs_changed", details=[])
    elif not active and store.read(attempt, "completion.json", "completion", operation=attempt["operation"]) is not None:
        completed_observation(store, observation)
    elif not active and store.repair_intent(attempt) is not None:
        recover_transfer(store, observation, jobs)
    else:
        _resume_jobs(store, observation, active)


def _interrupted_preparation(store, observation, active):
    preparation = observation.submissions["gwflow_prepare"]
    attempt = observation.attempt
    return ((preparation.state in ("failed", "cancelled")
             or preparation.backend_state in (BackendStatus.FAILED, BackendStatus.CANCELLED))
            and not active and observation.work_present
            and not any(owned_files.exists(store.execution_dir(attempt, local)) for local in attempt["executions"]))


def _unfinished_completion(store, observation, active):
    attempt = observation.attempt
    jobs = observation.submissions
    finishing = jobs["gwflow_complete"]
    return (not active and (finishing.state in ("failed", "cancelled")
                            or finishing.state == "pending" and finishing.intent is not None)
            and all(jobs[local].state == "complete" for local in predecessors(attempt, "gwflow_complete"))
            and not store.exists(attempt, "completion.json"))


def _resume_jobs(store, observation, active):
    attempt = observation.attempt
    jobs = observation.submissions
    pending = pending_submissions(attempt, jobs)
    failed = any(item.state in ("failed", "cancelled") and local not in pending for local, item in jobs.items())
    if _interrupted_preparation(store, observation, active):
        _restart_preparation(store, observation)
    elif _unfinished_completion(store, observation, active):
        if is_composite(observation.structure):
            store.check_inputs(attempt)
            observation.action, observation.reason = "continue", "retry interrupted composite Completion"
            observation.reason_code = "submissions_pending"
            observation.pending = ["gwflow_complete"]
        else:
            recover_transfer(store, observation, jobs)
    elif retry_observation(store, observation, jobs):
        return
    elif not failed and pending:
        if store.exists(attempt, "inputs.json"):
            store.check_inputs(attempt)
        observation.action, observation.reason = "continue", "continue known submissions without repeating admitted work"
        observation.reason_code = "submissions_pending"
        observation.pending = pending
    elif active:
        observation.action, observation.reason = "active", "queued/running work: " + ", ".join(active)
        observation.reason_code = "jobs_active"
    elif store.execution_ready(attempt):
        observation.action, observation.reason = "reuse", "checked completion and retained metadata match"
        observation.reason_code = "results_valid"
    else:
        observation.action, observation.reason = "blocked", "incomplete attempt or damaged results; retry/recovery is not yet supported"
        observation.reason_code = "validation_failed"


def _restart_preparation(store, observation):
    attempt = observation.attempt
    if store.exists(attempt, "inputs.json"):
        store.check_inputs(attempt)
    observation.action, observation.reason = "prepare", "restart interrupted preparation in the same attempt"
    observation.reason_code = "jobs_require_retry"
    observation.repeated_jobs.update(lifecycle_jobs(observation.structure["targets"]))
    observation.pending = lifecycle_jobs(ordered_targets(attempt["structure"]))
    observation.retry = ordered_targets(attempt["structure"])
