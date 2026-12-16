"""Identify a managed workflow invocation."""

from gwf.core import Context


class ManagedContext(Context):
    """Identify the managed executable without changing gwf command objects."""

    def inspection_options(self):
        return ["--resolved-workflow", str(self.workflow_file), self.workflow_obj, "--backend", self.backend]
