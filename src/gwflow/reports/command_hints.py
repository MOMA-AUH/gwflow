"""Reproduce the invocation options for a suggested follow-up command."""

from dataclasses import dataclass


@dataclass(frozen=True)
class CommandHints:
    prefix: tuple[str, ...] = ("gwflow",)
    plain: bool = False
    selectors: tuple[str, ...] = ()

    def __call__(self, *arguments):
        command = [*self.prefix, *arguments]
        if self.plain and arguments[0] in ("run", "status"):
            command.append("--plain")
        return command
