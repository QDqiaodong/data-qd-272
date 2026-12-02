"""Controllable session worker used by test_session.py.

It is a real session-mode script started by ``SessionListener.replace``::

    python session_fixture.py --session CONTROL_FD LABEL HUB_PORT

The independent loopback control connection to the test Hub records every
``handle`` entry as ``enter <label> <seq> <request-hex>`` and supports
test-driven blocking: a request line starting with ``HOLD`` announces
``held <label> <seq>`` and blocks until the Hub sends ``release <seq>`` (or
``release-all``).  ``HOLD-BIG`` returns exactly 131072 bytes after release.
Other special lines exercise error paths; every ordinary request is echoed
with the generation label prefix so responses reveal the generation that
served them.
"""

import socket
import threading

from worker import run_session_worker


class _State:
    def __init__(self, label, hub):
        self.label = label
        self.hub = hub
        self.event_lock = threading.Lock()
        self.seq = 0
        self.seq_lock = threading.Lock()
        self.gates = {}
        self.gates_lock = threading.Lock()
        self._stopped = False

    def event(self, text):
        try:
            with self.event_lock:
                self.hub.sendall(text.encode('ascii') + b'\n')
        except OSError:
            pass

    def next_seq(self):
        with self.seq_lock:
            self.seq += 1
            return self.seq

    def command_loop(self):
        buffered = b''
        try:
            while not self._stopped:
                chunk = self.hub.recv(4096)
                if not chunk:
                    return
                buffered += chunk
                while b'\n' in buffered:
                    line, buffered = buffered.split(b'\n', 1)
                    text = line.decode('ascii', 'replace').strip()
                    if text.startswith('release '):
                        try:
                            seq = int(text.split()[1])
                        except (ValueError, IndexError):
                            continue
                        with self.gates_lock:
                            gate = self.gates.pop(seq, None)
                        if gate is not None:
                            gate.set()
                    elif text == 'release-all':
                        with self.gates_lock:
                            gates = list(self.gates.values())
                            self.gates.clear()
                        for gate in gates:
                            gate.set()
                    elif text == 'quit':
                        self._stopped = True
                        return
        except OSError:
            return


def initialize(label, *args):
    hub_port = int(args[0])
    hub = socket.create_connection(('127.0.0.1', hub_port), timeout=15)
    state = _State(label, hub)
    state.event('init ' + label)
    # The startup verdict is the first line the Hub sends; read it before
    # starting the command reader so the two readers never share the socket.
    reply = b''
    while not reply.endswith(b'\n'):
        chunk = hub.recv(256)
        if not chunk:
            raise RuntimeError('hub closed before init verdict')
        reply += chunk
    verdict = reply.strip()
    if verdict != b'ok':
        raise RuntimeError(verdict.decode('ascii', 'replace') or 'rejected')
    threading.Thread(target=state.command_loop, name='session-fixture-hub',
                     daemon=True).start()
    return state


def handle(state, request):
    seq = state.next_seq()
    state.event('enter %s %d %s' % (state.label, seq, request.hex()))
    line = request[:-1] if request.endswith(b'\n') else request

    if line.startswith(b'HOLD'):
        gate = threading.Event()
        with state.gates_lock:
            state.gates[seq] = gate
        state.event('held %s %d' % (state.label, seq))
        if not gate.wait(timeout=60):
            raise RuntimeError('hold for %s seq %d was never released'
                               % (state.label, seq))
        with state.gates_lock:
            state.gates.pop(seq, None)
        if line == b'HOLD-BIG':
            return b'Z' * 131072
        return b'held-response %s %d\n' % (state.label.encode('ascii'), seq)

    if line == b'BIG':
        return b'Q' * 131072

    if line == b'BAD-RETURN':
        # Deliberately not bytes-like: the listener must answer ERR handler.
        return 'not-bytes'

    if line == b'RAISE':
        raise RuntimeError('fixture handler failure')

    return state.label.encode('ascii') + b':' + request


if __name__ == '__main__':
    run_session_worker(initialize, handle)
