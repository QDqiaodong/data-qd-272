"""Compact managed-handover demo with real pids, slots and kernel queue depth."""

import socket
import time
from pathlib import Path

from activation import ManagedListener, TransitionError

WORKER = Path(__file__).with_name('worker.py')
MISSING = Path(__file__).with_name('no_such_worker.py')


def wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise RuntimeError('demo condition not reached in time')
        time.sleep(0.01)


def queue_depth(port):
    """Unaccepted connections queued on the LISTEN socket (from /proc/net/tcp)."""
    with open('/proc/net/tcp') as handle:
        for row in handle.read().splitlines()[1:]:
            parts = row.split()
            if parts[3] == '0A' and int(parts[1].rsplit(':', 1)[1], 16) == port:
                return int(parts[4].split(':')[1], 16)
    return 0


def show(listener, note):
    snap = listener.snapshot()
    print('  %-24s active=%-7s starting=%-7s draining=%-7s in_use=%d kernel_queue=%d'
          % (note, snap['active'], snap['starting'], snap['draining'],
             snap['in_use'], queue_depth(listener.address[1])))


def recv_line(conn):
    data = b''
    while not data.endswith(b'\n'):
        data += conn.recv(256)
    return data


if __name__ == '__main__':
    with ManagedListener(connection_limit=2) as listener:
        print('listening on %s:%d' % listener.address)
        v1 = listener.replace(WORKER, 'v1')

        print('scenario 1: candidate fails, previous generation keeps serving')
        try:
            listener.replace(MISSING, 'bad')
        except TransitionError as exc:
            print('  replace rejected: reason=%s (%s)' % (exc.reason, exc))
        show(listener, 'after failed candidate')

        print('scenario 2: active generation exits, queued connections wait')
        a = socket.create_connection(listener.address)  # accepted by v1, stays silent
        wait_for(lambda: listener.snapshot()['in_use'] == 1)
        v2 = listener.replace(WORKER, 'v2')
        show(listener, 'v2 took over')
        c = socket.create_connection(listener.address)  # accepted by v2, stays silent
        wait_for(lambda: listener.snapshot()['in_use'] == 2)
        e = socket.create_connection(listener.address)  # no slot left: stays queued
        e.sendall(b'EE\n')
        wait_for(lambda: queue_depth(listener.address[1]) == 1)
        show(listener, 'slots full, E queued')
        try:
            listener.replace(WORKER, 'vX')
        except TransitionError as exc:
            print('  replace with two generations alive: reason=%s' % exc.reason)
        v2.kill()
        wait_for(lambda: listener.snapshot()['active'] is None)
        print('  v2 (pid %d) killed; C sees: %r' % (v2.pid, c.recv(16)))
        show(listener, 'active slot empty')

        print('scenario 3: the next generation takes over the queued connection')
        v3 = listener.replace(WORKER, 'v3')
        print('  E answered: %r' % recv_line(e))
        a.sendall(b'AA\n')
        print('  A answered: %r' % recv_line(a))
        wait_for(lambda: listener.snapshot()['draining'] is None)
        show(listener, 'v1 drained, exited')
        for conn in (a, c, e):
            conn.close()
    print('closed; v3 (pid %d) reaped: %s' % (v3.pid, v3.poll() is not None))
