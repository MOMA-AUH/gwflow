"""Author independent Tasks and register them in managed workflows."""

from gwflow.authoring.shell_templates import shell
from gwflow.authoring.workflow import Task, Workflow, task_template

__all__ = ["Task", "Workflow", "shell", "task_template"]
