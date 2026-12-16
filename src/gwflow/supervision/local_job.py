"""Own one local job's descendants until none can continue computing."""

import os
import select
import signal
import subprocess
import sys

from gwflow.supervision.descendants import become_subreaper, stop_descendants

# These exit codes attest that cleanup completed. An unhandled supervisor
# exception exits with 1, and cannot establish that its descendants stopped.
COMPLETED = 0
FAILED = 100
CANCELLED = 101
CONFIRMED_TERMINATION = frozenset((COMPLETED, FAILED, CANCELLED))


def main():
    # A separate subreaper per job prevents cancellation from touching siblings.
    become_subreaper()
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        # The worker keeps this socket open. EOF requests termination, including
        # if the worker dies, without a signal racing supervisor initialization.
        if select.select([sys.stdin], [], [], 0)[0]:
            return CANCELLED
        # Announce startup before any job can run, even if the worker loses the
        # launch response and this supervisor subsequently exits.
        os.write(sys.stdin.fileno(), b"1")
        process = subprocess.Popen([sys.executable, "-m", "gwf.exec", sys.argv[1]], stdin=subprocess.DEVNULL)
        while process.poll() is None:
            if stopping or select.select([sys.stdin], [], [], 0.025)[0]:
                return CANCELLED
        return COMPLETED if process.returncode == 0 else FAILED
    finally:
        stop_descendants()


if __name__ == "__main__":
    sys.exit(main())
