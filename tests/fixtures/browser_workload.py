"""Captured-observation workload, independent of workflow and backend inspection."""

import time

from gwflow.authoring.names import public_job_name
from gwflow.browser.app import StatusBrowser


class Snapshot(dict):
    """Allow resource checks to observe collection without keeping data alive."""


def captured_snapshot():
    tasks = []
    states = ['reusable'] * 14 + ['running'] * 4 + ['failed'] * 6
    states += ['pending', 'repairable', 'queued', 'blocked'] * 19
    for index, state in enumerate(states):
        name = 'mapping_' + 'long_reference_' * 8 + f'__sample_{index:03d}'
        jobs = [dict(local=f'job_{job:02d}', name=f'{name}__job_{job:02d}',
                     state='completed' if state == 'reusable' else 'pending',
                     observed_state='completed' if state == 'reusable' else 'pending',
                     requires_repetition=False, submission=None, backend_id=None,
                     logs={'stdout': f'/captured/logs/{name}/{job}.stdout',
                           'stderr': f'/captured/logs/{name}/{job}.stderr'}) for job in range(10)]
        tasks.append(dict(name=name, instance_key=f'sample_{index:03d}',
                          state=state, completed=10 if state == 'reusable' else 0, total=10,
                          detail='', jobs=jobs, next_action='Reuse' if state == 'reusable' else 'Inspect',
                          reason='captured workload'))
    return Snapshot(finished=time.time(), total=100, tasks=tasks,
                    groups=[dict(key='mapping@captured.main', label='mapping',
                                 members=[task['name'] for task in tasks[:24]]),
                            dict(key='large@captured.other', label='large_' + 'group_' * 25,
                                 members=[task['name'] for task in tasks[24:]])],
                    notices='Workflow blocked: sample_099; inspect its diagnostics before running.')


def captured_tree_snapshot(samples_per_basket=1024):
    """Two Baskets of Sort instances. One failed Sort holds up Market."""
    tasks = []
    baskets, sorts = [], []
    prefix = "Sort_" + "fruit_samples_" * 7 + "by_name"
    failed = f"Market/Baskets__west/{prefix}__sample_{samples_per_basket - 1:04d}"

    def observe(name, *, key=None, composite=False, cause=None):
        state = "failed" if name == failed or cause else "reusable"
        locals_ = ["gwflow_prepare", "gwflow_complete"]
        states = ["completed", "pending" if cause else "completed"]
        if not composite:
            locals_.insert(1, "sort")
            states = ["completed", "failed", "pending"] if name == failed else ["completed"] * 3
        jobs = [dict(local=local, name=public_job_name(name, local), state=status, observed_state=status,
                     requires_repetition=False, submission=None, backend_id=None, logs={})
                for local, status in zip(locals_, states)]
        tasks.append(dict(name=name, instance_key=key, in_composition=True, composite=composite,
                          state=state, cause=cause, completed=int(not composite and name != failed), total=int(not composite),
                          detail=f"Task {cause} failed" if cause else "", jobs=jobs,
                          next_action="Reuse" if state == "reusable" else "Retry", reason="captured workload"))

    for key in ("west", "east"):
        basket = f"Market/Baskets__{key}"
        baskets.append(basket)
        for index in range(samples_per_basket):
            sample = f"sample_{index:04d}"
            sorts.append(f"{basket}/{prefix}__{sample}")
            observe(sorts[-1], key=sample)
        observe(basket, key=key, composite=True, cause=failed if key == "west" else None)
    observe("Market", composite=True, cause=failed)
    return Snapshot(finished=time.time(), total=len(tasks), tasks=tasks,
                    groups=[dict(key="Baskets@fruit.Baskets", label="Baskets", members=baskets),
                            dict(key=prefix + "@fruit.Sort", label=prefix, members=sorts),
                            dict(key="Market@fruit.Market", label="Market", members=["Market"])])


class CapturedBrowser(StatusBrowser):
    """Feed captured observations through the same completed-inspection interface."""

    def __init__(self, *, snapshot_factory=captured_snapshot, status_interval=0.1, **options):
        super().__init__(([], ()), **options)
        self.acquisitions = 0
        self.snapshot_factory = snapshot_factory
        self.status_interval = status_interval

    async def action_refresh(self):
        self.acquisitions += 1
        await self.accept_inspection(self.snapshot_factory())

    async def on_mount(self, event):
        event.prevent_default()
        await self.action_refresh()
        self.set_interval(self.status_interval, self.inspect_progress)
