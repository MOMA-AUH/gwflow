"""Text report example. Each computation appends its name to trace.txt."""

from pathlib import Path
from shlex import quote

from gwflow import CompositeTask, Task, shell, task_template


def trace(name):
    path = quote(str(Path("trace.txt").resolve()))
    literal = path.replace("{", "{{").replace("}", "}}")
    return f"echo {name} >> {literal}\n"


def retain_text_files(task, target):
    for name in target.outputs:
        task.retain(name, source=target.output(name), path=name + ".txt")


@task_template
def Left(source):
    """Label one line and index its batch ID by line number."""
    task = Task(inputs=[source])
    write = task.target("write", inputs=task.inputs, outputs=["data", "index", "diagnostics"])
    write << shell(trace("Left") + r"""
        batch=$(python -c 'import uuid; print(uuid.uuid4())')
        echo "$batch"
        printf '%s ' "$batch" > data
        cat {source} >> data
        printf '1 %s\n' "$batch" > index
        wc -c data index > diagnostics
    """, source=source)
    retain_text_files(task, write)
    return task


@task_template
def Right(source):
    return copy_text(source, "Right")


@task_template
def Outside(report):
    return copy_text(report, "Outside")


def copy_text(source, name):
    task = Task(inputs=[source])
    copy = task.target("copy", inputs=task.inputs, outputs=["text"])
    copy << shell(trace(name) + "cat {source} > text", source=source)
    retain_text_files(task, copy)
    return task


@task_template
def Join(data, index, right, *, index_first=False):
    task = Task(inputs=[data, index, right])
    combine = task.target("combine", inputs=task.inputs, outputs=["summary", "diagnostics"])
    order = "{index} {data}" if index_first else "{data} {index}"
    combine << shell(trace("Join") + "cat " + order + " {right} > summary\nwc -l summary > diagnostics",
                     data=data, index=index, right=right)
    retain_text_files(task, combine)
    return task


@task_template
def Pair(source, extra, *, index_first=False):
    task = CompositeTask(inputs=[source, extra])
    left = task.task(Left(source))
    right = task.task(Right(extra))
    join = task.task(Join(left.outputs["data"], left.outputs["index"], right.outputs["text"],
                          index_first=index_first))
    task.retain("report", source=join.outputs["summary"])
    return task
