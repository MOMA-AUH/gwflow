"""Read and validate generation-specific submission and recovery evidence."""

from gwf.exceptions import WorkflowError

from gwflow.attempts import records as attempt_records
from gwflow.attempts.identifiers import valid_identifier
from gwflow.authoring.dependency_graph import predecessors
from gwflow.authoring.names import local_job_name, public_job_name
from gwflow.authoring.workflow import lifecycle_jobs
from gwflow.inspection.errors import InspectionBlocker


def submission_name(job, admission):
    return f"{job}__{admission}"


def intent_public_name(intent):
    return intent["job"].rsplit("__", 1)[0]


def intent_local_name(attempt, intent):
    return local_job_name(attempt["task"], intent_public_name(intent))


def _valid_dependencies(attempt, local, dependencies):
    if not isinstance(dependencies, list) or len(dependencies) != len(predecessors(attempt, local)):
        return False
    for dependency, expected in zip(dependencies, predecessors(attempt, local)):
        if (not isinstance(dependency, dict) or set(dependency) != {"local", "job", "admission", "submission", "backend"}
                or dependency["local"] != expected or not valid_identifier(dependency["admission"])
                or not _known_job(attempt, dependency["job"], expected)
                or dependency["submission"] != submission_name(dependency["job"], dependency["admission"])
                or not isinstance(dependency["backend"], dict)):
            return False
    return True


def intent_path(attempt, local):
    generation = attempt["jobs"][local].rsplit("__", 1)[-1]
    return f"submissions/{generation}/{local}-intent.json"


def _known_job(attempt, job, local=None):
    if not isinstance(job, str):
        return False
    prefix, _, generation = job.rpartition("__")
    names = [local] if local is not None else lifecycle_jobs(attempt["executions"])
    return valid_identifier(generation) and prefix in {public_job_name(attempt["task"], name) for name in names}


@attempt_records.observing
def read_intent(store, attempt, local):
    path = intent_path(attempt, local)
    record = store.read(attempt, path, "submission-intent", **store.job_identity(attempt, local))
    if record is None:
        if store.exists(attempt, path):
            raise InspectionBlocker("submission_unresolved", f"Malformed submission intent for {public_job_name(attempt['task'], local)}")
        for previous in recorded_intents(store, attempt):
            if previous["job"] == attempt["jobs"][local] and read_rejection(store, attempt, previous) is None:
                raise InspectionBlocker("submission_unresolved", f"unresolved submission: {previous['submission']}; current intent is missing")
        return None
    admission = record.get("admission")
    if (not valid_identifier(admission) or record.get("submission") != submission_name(attempt["jobs"][local], admission)
            or record.get("producers") != (attempt["producers"] if local == "gwflow_prepare" else {})
            or not isinstance(record.get("backend"), dict) or not _valid_dependencies(attempt, local, record.get("dependencies"))
            or store.read(attempt, f"admissions/{admission}/intent.json", "submission-intent") != record):
        raise InspectionBlocker("submission_unresolved", f"Malformed submission intent for {public_job_name(attempt['task'], local)}")
    return record


def _recorded_admission_tokens(store, attempt):
    # A recovery receipt still identifies an admission if its archive is lost.
    records = store.records(attempt)
    return sorted(set(records.names("admissions")).union(records.names("recoveries")))


@attempt_records.observing
def recorded_intents(store, attempt):
    """Read archived submission identities, including replaced retry admissions."""
    return [archived_intent(store, attempt, token)
            for token in _recorded_admission_tokens(store, attempt)]


def archived_intent(store, attempt, token):
    if not valid_identifier(token):
        raise InspectionBlocker("submission_unresolved", "Malformed admission archive")
    record = store.read(attempt, f"admissions/{token}/intent.json", "submission-intent")
    if (record is None or record.get("admission") != token
            or not _known_job(attempt, record.get("job"))
            or record.get("submission") != submission_name(record["job"], token)
            or not isinstance(record.get("backend"), dict)):
        raise InspectionBlocker("submission_unresolved", f"unresolved submission: admission {token} has unreadable history")
    return record


def identity(intent):
    return {key: intent[key] for key in ("job", "admission", "submission", "backend")}


def read_rejection(store, attempt, intent):
    return store.read(attempt, f"admissions/{intent['admission']}/rejected.json", "submission-rejected",
                      **identity(intent))


def slurm_completion_failure(store, attempt, intent):
    if intent["backend"] != {"name": "slurm"}:
        return None
    path = f"admissions/{intent['admission']}/slurm-failure.json"
    record = store.read(attempt, path, "slurm-completion-failure", **identity(intent))
    if record is None and not store.exists(attempt, path):
        return None
    if record is None or record.get("state") not in ("failed", "cancelled"):
        raise WorkflowError(f"Malformed Slurm Completion failure for {intent['submission']}")
    return record


def recovery_path(intent, source_attempt):
    group = "recoveries" if source_attempt is None else "transition-recoveries"
    return f"{group}/{intent['admission']}/recovery.json"


@attempt_records.observing
def read_recovery(store, attempt, intent, *, source_attempt=None):
    path = recovery_path(intent, source_attempt)
    expected = {} if source_attempt is None else {"source_attempt": source_attempt}
    record = store.read(attempt, path, "operator-recovery", **identity(intent), **expected)
    if record is None and not store.exists(attempt, path):
        return None
    if (record is None or record.get("assertion") != "whole-task-inactive"
            or not valid_identifier(record.get("recovery")) or type(record.get("asserted_at_ns")) is not int
            or record["asserted_at_ns"] <= 0):
        raise WorkflowError(f"Malformed operator recovery for {intent['submission']}")
    return record


def success_evidence(store, attempt, local, intent):
    token = intent["admission"]
    if local == "gwflow_prepare":
        record = store.input_baseline(attempt)
    else:
        record = store.checked_target(attempt, local, check_files=False)
    return record is not None and record.get("admission") == token


def _recorded_success(store, attempt, local, intent):
    if local == "gwflow_complete":
        return store.compaction_succeeded(attempt, intent)
    outcome = store.read(attempt, f"admissions/{intent['admission']}/outcome.json", "job-outcome", **identity(intent))
    return outcome is not None and outcome.get("state") == "complete"


def _fallback_success(store, attempt, local, intent):
    if local == "gwflow_complete":
        return False  # Completion always requires successful compaction.
    try:
        return success_evidence(store, attempt, local, intent)
    except (WorkflowError, OSError):
        return False


def succeeded(store, attempt, local, intent):
    return _recorded_success(store, attempt, local, intent) or _fallback_success(store, attempt, local, intent)


def dependencies_current(attempt, intent):
    return all(item["job"] == attempt["jobs"][item["local"]] for item in intent["dependencies"])


@attempt_records.observing
def _without_recorded_success(store, attempt, dependencies):
    remaining = []
    for dependency in dependencies:
        previous = store.read(attempt, f"admissions/{dependency['admission']}/intent.json", "submission-intent")
        expected = {key: value for key, value in dependency.items() if key != "local"}
        if previous is None or identity(previous) != expected:
            raise WorkflowError("Scheduled dependency generation does not match")
        local = dependency["local"]
        if not _recorded_success(store, attempt, local, previous):
            remaining.append((local, previous))
    return remaining


def require_dependencies(store, attempt, intent):
    if not dependencies_current(attempt, intent):
        raise WorkflowError("Scheduled dependency execution generation was replaced")
    if not intent["dependencies"]:
        return
    # One observation covers all recorded outcomes. Other evidence of a
    # preparation can involve producers, so it must wait until that ends.
    for local, previous in _without_recorded_success(store, attempt, intent["dependencies"]):
        if not _fallback_success(store, attempt, local, previous):
            raise WorkflowError("Scheduled dependency lacks checked success evidence")


def earlier_admission_tokens(store, attempt, current_intents):
    selected = {intent["admission"] for intent in current_intents if intent is not None}
    return [token for token in _recorded_admission_tokens(store, attempt) if token not in selected]
