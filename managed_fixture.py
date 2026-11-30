"""Controllable managed worker used by the managed-listener tests.

The first extra argument is the TCP port of the test's control hub.
``initialize`` reports ``init <label>`` and blocks until the hub answers
``ok`` (proceed) or anything else (startup fails with that reason).
``handle`` consumes the first chunk of the request, announces ``half``,
then completes the line protocol like ``worker.py`` and announces ``done``.
All events are driven by the test over the control connection, so no
timing sleeps are involved.
"""

import socket
import threading

from worker import run_managed


class _State:
    def __init__(self, label, control):
        self.label = label
        self.control = control
        self.lock = threading.Lock()
        self.seq = 0

    def notify(self, text):
        with self.lock:
            self.control.sendall(text.encode('ascii') + b'\n')


def initialize(label, *args):
    control = socket.create_connection(('127.0.0.1', int(args[0])))
    state = _State(label, control)
    state.notify('init ' + label)
    reply = b''
    while not reply.endswith(b'\n'):
        chunk = control.recv(256)
        if not chunk:
            raise RuntimeError('control channel closed')
        reply += chunk
    reply = reply.strip()
    if reply == b'ok':
        return state
    raise RuntimeError(reply.decode('ascii', 'replace') or 'rejected')


def handle(state, connection):
    with state.lock:
        state.seq += 1
        seq = state.seq
    state.notify('start %s %d' % (state.label, seq))
    buf = connection.recv(4096)
    state.notify('half %s %d' % (state.label, seq))
    while b'\n' not in buf:
        chunk = connection.recv(4096)
        if not chunk:
            break
        buf += chunk
    if not buf.endswith(b'\n') or len(buf) > 256:
        connection.sendall(b'ERR framing\n')
    else:
        connection.sendall(state.label.encode('ascii') + b':' + buf)
    state.notify('done %s %d' % (state.label, seq))


if __name__ == '__main__':
    run_managed(initialize, handle)
