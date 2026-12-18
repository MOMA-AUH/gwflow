"""A Market with two independent fruit lists and a reader of both."""

from gwflow import CompositeTask, Task, Workflow, shell, task_template


@task_template
def Sort(source):
    task = Task(inputs=[source])
    sort = task.target("sort", inputs=task.inputs, outputs=["sorted"])
    sort << shell("LC_ALL=C sort {source} > sorted", source=source)
    task.retain("fruit", source=sort.output("sorted"), path="sorted.txt")
    return task


@task_template
def Baskets(first, second):
    task = CompositeTask(inputs=[first, second])
    for name, source in (("A", first), ("B", second)):
        basket = task.task(Sort(source), alias=name)
        task.retain(name, source=basket.outputs["fruit"])
    return task


@task_template
def Count(first, second):
    task = Task(inputs=[first, second])
    count = task.target("count", inputs=task.inputs, outputs=["counts"])
    count << shell("LC_ALL=C sort -m {first} {second} | uniq -c > counts", first=first, second=second)
    task.retain("counts", source=count.output("counts"), path="counts.txt")
    return task


@task_template
def Market(first, second):
    task = CompositeTask(inputs=[first, second])
    baskets = task.task(Baskets(first, second))
    count = task.task(Count(baskets.outputs["A"], baskets.outputs["B"]))
    task.retain("counts", source=count.outputs["counts"])
    return task


gwf = Workflow()
gwf.task(Market("a.txt", "b.txt"))
