"""Install report-task, then use this file as workflow.py beside the two inputs."""

from gwflow import Workflow
from report_task.pair import Pair


gwf = Workflow()
pair = gwf.task(Pair("input.txt", "extra.txt"))
