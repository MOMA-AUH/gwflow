"""Select managed adapters and preserve gwf backend discovery."""

from gwf.backends import create_backend as gwf_create_backend
from gwf.backends.exceptions import BackendError

from gwflow.backends.local import ManagedLocalBackend, ManagedLocalOps


def create_backend(name, working_dir, config):
    if name == "slurm":
        from gwflow.backends.slurm import create_slurm_backend
        return create_slurm_backend(working_dir, config)
    if name != "local":
        return gwf_create_backend(name, working_dir=working_dir, config=config)
    settings = config.get_namespace("backend.local")
    if settings:
        raise BackendError("Local workers are selected by workflow directory; remove retired "
                           "backend.local settings (including host/port). Use gwflow workers in that directory.")
    ops = ManagedLocalOps(working_dir)
    try:
        return ManagedLocalBackend(working_dir, name="local", ops=ops)
    except BaseException:
        ops.close()
        raise
