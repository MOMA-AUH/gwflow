"""Two independent Pair instances use the same standalone Left output."""

from gwflow import CompositeTask, Workflow, task_template
from report_task.pair import Left, Pair


@task_template
def Batch(source, extra):
    batch = CompositeTask(inputs=[source, extra])
    for key in ("A", "B"):
        pair = batch.task(Pair(source, extra), key=key)
        batch.retain(key, source=pair.outputs["report"])
    return batch


gwf = Workflow()
common = gwf.task(Left("extra.txt"))
gwf.task(Batch("input.txt", common.outputs["data"]))
