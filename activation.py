"""Keep a listening socket available across separate worker processes."""

import socket
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path


class Listener:
    def __init__(self, backlog=8):
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        with ExitStack() as cleanup:
            cleanup.callback(self._socket.close)
            self._socket.bind(('127.0.0.1', 0))
            self._socket.listen(backlog)
            self.address = self._socket.getsockname()
            cleanup.pop_all()
        self._worker = None

    def start(self, worker, *args):
        if self._socket.fileno() < 0:
            raise RuntimeError('listener is closed')
        if self._worker is not None and self._worker.poll() is None:
            raise RuntimeError('a worker is already running')
        fd = self._socket.fileno()
        self._worker = subprocess.Popen([sys.executable, str(Path(worker)), str(fd), *args], pass_fds=(fd,))
        return self._worker

    def close(self):
        try:
            if self._worker is not None and self._worker.poll() is None:
                self._worker.terminate()
                try:
                    self._worker.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self._worker.kill()
                    self._worker.wait()
        finally:
            self._socket.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
