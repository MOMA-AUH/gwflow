"""Common symbols and Rich styles for observed Task and job states."""

STATE_STYLES = {
    "pending": ("○", "magenta"), "queued": ("◷", "cyan"),
    "preparing": ("↻", "blue"), "running": ("▶", "blue"), "finishing": ("↗", "blue"),
    "active": ("▶", "blue"),
    "reusable": ("✓", "green"), "completed": ("✓", "green"),
    "repairable": ("◇", "yellow"), "deferred": ("…", "yellow"),
    "failed": ("✗", "bold red"), "canceled": ("⊘", "red"),
    "blocked": ("!", "bold yellow"), "unknown": ("?", "yellow"),
}
