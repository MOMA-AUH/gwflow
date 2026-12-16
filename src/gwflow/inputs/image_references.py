"""Parse and bind image declarations without pulling images."""

import hashlib
import os
import re
from pathlib import Path

from gwf.exceptions import WorkflowError
from gwf.executors import Bash

from gwflow.inputs.declared_paths import declared_path

# Docker distribution reference grammar, shared by both registry transports.
# https://github.com/distribution/reference/blob/main/regexp.go
REGISTRY_PREFIXES = ("docker://", "oras://")
_IMAGE_FORMS = "image must be a local SIF pathname, a docker:// reference, or a digest-pinned oras:// reference"
_COMPONENT = r"[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*"
_HOST_PART = r"[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?"
_HOST = rf"(?:{_HOST_PART}(?:\.{_HOST_PART})*|\[[a-fA-F0-9:]+\])(?::[0-9]+)?"
_DIGEST = r"[A-Za-z][A-Za-z0-9]*(?:[-_+.][A-Za-z][A-Za-z0-9]*)*:[a-fA-F0-9]{32,}"
_REGISTRY_REFERENCE = re.compile(
    rf"(?P<name>(?:{_HOST}/)?{_COMPONENT}(?:/{_COMPONENT})*)"
    rf"(?::[a-zA-Z0-9_][a-zA-Z0-9_.-]{{0,127}})?(?:@(?P<digest>{_DIGEST}))?"
)


def reference(value):
    try:
        value = os.fspath(value)
    except TypeError as error:
        raise WorkflowError(_IMAGE_FORMS) from error
    if not isinstance(value, str) or not value or "\0" in value:
        raise WorkflowError(_IMAGE_FORMS)
    if value.startswith(REGISTRY_PREFIXES):
        transport, source = value.split("://", 1)
        match = _REGISTRY_REFERENCE.fullmatch(source)
        if match is None or len(match["name"]) > 255:
            raise WorkflowError(f"Malformed {transport}:// image reference")
        digest = match["digest"]
        if transport == "oras" and (digest is None or not digest.startswith("sha256:")):
            raise WorkflowError("Pin the oras:// image reference with @sha256: and the 64 lowercase hex digits "
                                "of the registry manifest digest")
        if digest is not None:
            algorithm, encoded = digest.split(":", 1)
            length = {"sha256": 64, "sha384": 96, "sha512": 128}.get(algorithm)
            if length is None:
                raise WorkflowError(f"Unsupported image digest algorithm: {algorithm!r}")
            if len(encoded) != length or encoded != encoded.lower():
                raise WorkflowError(f"Malformed {algorithm} image digest: {value!r}")
        return value
    if "://" in value or re.match(r"^[A-Za-z][A-Za-z0-9+.-]*:/", value):
        raise WorkflowError(_IMAGE_FORMS)
    return value


def binding(reference, working_dir):
    """Bind declarations to local paths without observing or acquiring images."""
    if not reference.startswith(REGISTRY_PREFIXES):
        return declared_path(reference, working_dir)
    root = os.environ.get("GWFLOW_IMAGE_CACHE", "~/.cache/gwflow/images")
    if not root:
        raise WorkflowError("GWFLOW_IMAGE_CACHE must name an image cache directory")
    try:
        cache = (Path(working_dir) / Path(root).expanduser()).resolve()
    except (OSError, RuntimeError, ValueError) as error:
        raise WorkflowError(f"Cannot resolve GWFLOW_IMAGE_CACHE {root!r}: {error}") from error
    key = hashlib.sha256(reference.encode()).hexdigest()
    return str(cache / (key + ".sif"))


def validate_executors(task, workflow):
    selected = {local: target for local, target in task.targets.items() if target.image is not None}
    if not selected:
        return
    boundaries = [(local, target.executor or workflow.executor, target.options)
                  for local, target in selected.items()]
    boundaries.extend((local, workflow.executor, {**workflow.defaults, **defaults})
                      for local, defaults in (("gwflow_prepare", workflow.preparation_defaults),
                                              ("gwflow_complete", workflow.completion_defaults)))
    for local, executor, options in boundaries:
        if any(value is not None and type(value) is not Bash for value in (executor, options.get("executor"))):
            raise WorkflowError(f"Container Task {local} requires the ordinary gwf Bash executor")
