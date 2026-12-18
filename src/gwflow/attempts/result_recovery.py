"""Assess result installation and repair from existing evidence."""

from dataclasses import dataclass
from pathlib import Path

from gwf.exceptions import WorkflowError

from gwflow.attempts import output_cleanup
from gwflow.attempts.validation import valid_metadata
from gwflow.storage import owned_files


@dataclass
class Recovery:
    action: str
    reason: str
    ownership: dict | None
    manifest: dict | None = None
    removal: dict | None = None


def read_manifest(store, attempt, sources, record):
    manifest = store.read(attempt, "manifest.json", "manifest", operation=attempt["operation"])
    retained = attempt["structure"]["retained"]
    if (manifest is None or record is None
            or manifest.get("sources") != sources or manifest.get("retained") != retained
            or any(manifest.get(key) != record[key] for key in ("copy", "staging", "destination", "staged_identity", "replaces"))
            or not valid_metadata(manifest.get("outputs"), [item["path"] for item in retained.values()])
            or any(manifest["outputs"][item["path"]]["size"] != sources[item["target"]]["outputs"][item["source"]]["size"]
                   for item in retained.values())):
        raise WorkflowError("Missing or malformed prepared transfer manifest")
    return manifest


def matches_manifest(root, manifest):
    return (owned_files.same_directory(owned_files.identity(root), manifest["staged_identity"])
            and owned_files.file_set(root) == set(manifest["outputs"])
            and ("files" not in manifest or output_cleanup.valid_files(manifest)
                 and all(output_cleanup.identity(root / path) == item for path, item in manifest["files"].items()))
            and owned_files.metadata(root, manifest["outputs"]) == manifest["outputs"])


class InvalidSources(WorkflowError):
    """Transfer cannot recover without another computation execution."""


def check_source(store, attempt, sources, local, filename):
    root = store.execution_dir(attempt, local) / "committed"
    if owned_files.metadata(root, [filename])[filename] != sources[local]["outputs"][filename]:
        raise WorkflowError(f"Retained transfer source changed: {local}/{filename}")


def result_sources(store, attempt, *, check_files):
    try:
        sources = store.source_evidence(attempt)
        if check_files:
            for item in attempt["structure"]["retained"].values():
                check_source(store, attempt, sources, item["target"], item["source"])
        return sources
    except (WorkflowError, OSError) as error:
        raise InvalidSources(f"Invalid transfer source: {error}") from error


@dataclass
class RepairObservation:
    sources: dict
    removal: dict | None


def inspect_repair(store, attempt):
    """Establish repair eligibility before invalidating the previous Completion."""
    store.validate_roots()
    if store.cleanup_record(attempt) is not None:
        raise InvalidSources("Work is marked for cleanup; repair requires fresh computation")
    sources = result_sources(store, attempt, check_files=True)
    requires_logical = bool(attempt["structure"].get("logical_inputs")) and store.completion_manifest(attempt) is None
    store.check_inputs(attempt, include_logical=requires_logical, allow_cleaned=True)
    removal = store.result_removal(attempt)
    return RepairObservation(sources, removal)


def _installation(store, attempt, manifest):
    record = store.read(attempt, "installation.json", "installation", operation=attempt["operation"])
    if (record is None or any(record.get(key) != manifest[key] for key in ("copy", "destination", "staged_identity"))
            or "removal" not in record or record["removal"] is not None and not owned_files.valid_identity(record["removal"])):
        raise WorkflowError("Missing or malformed repair installation intent")
    return record


def _checked_manifest(store, attempt, sources, record, *, installed):
    try:
        manifest = read_manifest(store, attempt, sources, record)
        root = store.result_dir(attempt) if installed else Path(manifest["staging"])
        if matches_manifest(root, manifest):
            if installed and store.repair_intent(attempt) is not None:
                _installation(store, attempt, manifest)
            return manifest
    except (WorkflowError, OSError):
        # A missing or damaged set may still be rebuilt from checked work.
        pass
    return None


def has_checked_installation(store, attempt):
    """The owned, installed set proves the pre-installation input check already passed."""
    if not store.exists(attempt, "transfer.json"):
        return False
    try:
        record = store.transfer_ownership(attempt)
        sources = result_sources(store, attempt, check_files=False)
        return _checked_manifest(store, attempt, sources, record, installed=True) is not None
    except (WorkflowError, OSError):
        return False


def check_transfer_inputs(store, attempt, *, repair, checked_installation):
    store.check_inputs(attempt, include_logical=repair is None and not checked_installation, allow_cleaned=repair is not None)


def inspect(store, attempt):
    """Check recovery eligibility without changing files or allocating identities."""
    store.validate_roots()
    repair = store.repair_intent(attempt)
    sources = result_sources(store, attempt, check_files=False)
    record = store.transfer_ownership(attempt)
    staging = store.staging_record(attempt)
    if (staging is not None and owned_files.exists(staging["destination"])
            and not owned_files.same_directory(owned_files.identity(staging["destination"]), staging["identity"])):
        raise WorkflowError("Transfer staging directory ownership changed")
    if repair is not None and repair["sources"] != sources:
        raise InvalidSources("Repair source execution evidence changed")
    destination = store.result_dir(attempt)
    identity = owned_files.identity(destination) if owned_files.exists(destination) else None
    installed = record is not None and owned_files.same_directory(identity, record["staged_identity"])
    old = (repair is not None and owned_files.same_directory(identity, repair["result_identity"])
           or record is not None and owned_files.same_directory(identity, record["replaces"]))
    if identity is not None and not (installed or old):
        raise WorkflowError("Cannot establish ownership of installed transfer results")
    if old:
        output_cleanup.check_replacement(store, attempt)
    if record is not None and owned_files.exists(Path(record["staging"])):
        if not owned_files.same_directory(owned_files.identity(Path(record["staging"])), record["staged_identity"]):
            raise WorkflowError("Transfer staging ownership changed")
    manifest = _checked_manifest(store, attempt, sources, record, installed=installed)
    check_transfer_inputs(store, attempt, repair=repair, checked_installation=installed and manifest is not None)
    if manifest is not None:
        if installed:
            return Recovery("complete", "finish checked installed retained results under the same attempt", record, manifest)
        return Recovery("install", "install prepared retained-result set under the same attempt", record, manifest,
                        removal=identity)
    result_sources(store, attempt, check_files=True)
    return Recovery("copy", "rebuild owned retained results from checked work under the same attempt" if installed else
                    "restart retained-result copying from checked work under the same attempt", record,
                    removal=identity)
