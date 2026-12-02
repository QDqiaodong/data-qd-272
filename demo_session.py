"""Minimal SessionListener walkthrough: one TCP connection across a replace.

Run with::

    python3 demo_session.py

The demo uses ``worker.py``'s built-in session mode
(``run_session_worker`` with the default ``label:request`` echo handler), so
no extra worker script is required.  It shows:

* starting the first generation and serving pipelined requests on one
  connection;
* replacing the generation while that same connection stays open and then
  receiving the new generation's answer on the original socket;
* a candidate that cannot start -> ``TransitionError('startup-failed')`` with
  the previous generation still serving;
* write-direction half-close leading to the final EOF and listener shutdown
  reclaiming every process.

The full blocked-handover acceptance -- a handler held across ``quiescing``,
a killed candidate, a 128 KiB response with ``pending_output > 0`` and a
``startup-timeout`` -- is driven by ``test_session.py`` together with
``session_fixture.py``.
"""

import socket
import time
from pathlib import Path

from activation import SessionListener, TransitionError

WORKER = Path(__file__).with_name('worker.py')
MISSING = Path(__file__).with_name('no_such_session_worker.py')


def wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise RuntimeError('demo condition not reached in time')
        time.sleep(0.01)


def main():
    with SessionListener(backlog=8, connection_limit=2,
                         send_buffer=4096) as listener:
        print('session entry listening on 127.0.0.1:%d'
              % listener.address[1])

        v1 = listener.replace(WORKER, 'v1')
        print('started v1 pid=%d snapshot=%s'
              % (v1.pid, listener.snapshot()))

        client = socket.create_connection(listener.address, timeout=5)
        reader = client.makefile('rb')

        # Pipelined requests: responses come back in request order.
        client.sendall(b'hello session\npipelined\n')
        print('  reply 1:', reader.readline().decode().rstrip())
        print('  reply 2:', reader.readline().decode().rstrip())

        # Replace the processing generation; the client socket is untouched.
        v2 = listener.replace(WORKER, 'v2')
        wait_for(lambda: listener.snapshot()['draining'] is None)
        print('replaced -> v2 pid=%d; v1 exited poll=%s; snapshot=%s'
              % (v2.pid, v1.poll(), listener.snapshot()))

        client.sendall(b'after handover\n')
        print('  reply on the same connection:',
              reader.readline().decode().rstrip())

        # A candidate that fails to start is reclaimed; v2 keeps the session.
        try:
            listener.replace(MISSING, 'bad')
        except TransitionError as exc:
            print('candidate rejected: reason=%s (%s)' % (exc.reason, exc))
        print('  snapshot after failure:', listener.snapshot())
        client.sendall(b'still served by v2\n')
        print('  reply after failed candidate:',
              reader.readline().decode().rstrip())

        # The client finishes its write direction; after the last response the
        # server closes and the reader sees EOF.
        client.shutdown(socket.SHUT_WR)
        print('  remaining bytes after half-close:', reader.read())
        client.close()

    print('listener closed; v2 pid=%d reaped poll=%s' % (v2.pid, v2.poll()))


if __name__ == '__main__':
    main()
