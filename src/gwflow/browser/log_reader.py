"""Own the lifetime of a single browser evidence request."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path


class ReadOperation:
    """Own one file read, keeping blocking filesystem calls off the UI thread."""

    def __init__(self, request):
        self.directory = tempfile.TemporaryDirectory(prefix='gwflow-read-')
        self.root = Path(self.directory.name)
        with (self.root / 'result').open('wb') as output, (self.root / 'errors').open('wb') as errors:
            self.process = subprocess.Popen([sys.executable, '-m', 'gwflow._browser_read', json.dumps(request)],
                                            stdin=subprocess.DEVNULL, stdout=output, stderr=errors,
                                            start_new_session=True)

    def completed(self):
        return self.process.poll() is not None

    def outcome(self):
        if self.process.returncode:
            return {'error': (self.root / 'errors').read_text(errors='replace') or 'Read process failed.'}
        return json.loads((self.root / 'result').read_text())

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=0.2)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.directory.cleanup()
