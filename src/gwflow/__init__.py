"""Author independent Tasks and register them in managed workflows."""

from gwflow.authoring.shell_templates import shell
from gwflow.authoring.workflow import CompositeTask, Task, Workflow, task_template

__all__ = ["CompositeTask", "Task", "Workflow", "shell", "task_template"]
