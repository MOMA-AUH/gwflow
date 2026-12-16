"""Decide whether the fixed set of awaited attempts needs another inspection."""

from typing import Literal


def wait_outcome(snapshot) -> Literal["complete", "action_required", "poll"]:
    tasks = snapshot["tasks"]
    if not snapshot["scheduler_errors"] and all(task["complete"] for task in tasks):
        return "complete"
    if any(not (task["complete"] or task["pending"]) for task in tasks):
        return "action_required"
    return "poll"
