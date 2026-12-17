"""Reusable text producers and their recursive composition."""

from gwflow import CompositeTask, Task, shell, task_template


@task_template
def Left(source, *, trace=""):
    task = Task(inputs=[source])
    write = task.target("write", inputs=task.inputs, outputs=["text"])
    write << shell(trace + "cat {source} > text", source=source)
    task.retain("text", source=write.output("text"), path="value.txt")
    return task


@task_template
def Inner(source, *, trace=""):
    task = CompositeTask(inputs=[source])
    left = task.task(Left(source, trace=trace), alias="Left.v1", key="A__B", result_dir="outputs/left")
    task.retain("value", source=left.outputs["text"])
    return task


@task_template
def Right(source, *, trace=""):
    return Left(source, trace=trace)


@task_template
def Join(left, right, *, trace=""):
    task = Task(inputs=[left, right])
    combine = task.target("combine", inputs=task.inputs, outputs=["summary", "diagnostics"])
    combine << shell(trace + "cat {a} {b} > summary; wc -c summary > diagnostics", a=left, b=right)
    for name in combine.outputs:
        task.retain(name, source=combine.output(name), path=name + ".txt")
    return task


@task_template
def Pair(source):
    task = CompositeTask(inputs=[source, "extra.txt"])
    inner = task.task(Inner(source), result_dir="branch")
    right = task.task(Right("extra.txt"))
    join = task.task(Join(inner.outputs["value"], right.outputs["text"]))
    task.retain("report", source=join.outputs["summary"])
    return task
