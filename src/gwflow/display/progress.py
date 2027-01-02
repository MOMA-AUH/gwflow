"""Draw progress counts and bars without loading reports."""

from rich.text import Text


def progress_bar(completed, total, width=14):
    """Render counted progress consistently in interactive and static reports."""
    bar = Text("[", style="#808080 not dim not bold")
    if completed is None:
        bar.append("/" * width, "yellow not dim")
    else:
        filled = int(width * completed / total) if total else 0
        bar.append("❯" * filled, "green not dim")
        bar.append("›" * (width - filled))
    bar.append("]")
    return bar


def target_display(completed, total, width=14, *, fraction_width=0):
    """A branch without computation targets has no meaningful fraction or bar."""
    if not total:
        return Text("—")
    return progress_display(completed, total, width, fraction_width=fraction_width)


def progress_display(completed, total, width=14, *, fraction_width=0):
    fraction = f"{'?' if completed is None else completed}/{total}"
    text = Text(fraction.rjust(fraction_width) + " ", style="default not dim not bold")
    text.append_text(progress_bar(completed, total, width))
    return text
