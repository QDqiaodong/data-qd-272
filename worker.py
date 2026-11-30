"""Minimal one-request worker for the inherited listener example."""

import socket
import sys
import threading
import traceback


def serve(fd, label):
    with socket.socket(fileno=fd) as listener:
        listener.settimeout(5)
        connection, _ = listener.accept()
        with connection, connection.makefile('rb') as request:
            connection.settimeout(5)
            line = request.readline(257)
            if not line.endswith(b'\n') or len(line) > 256:
                connection.sendall(b'ERR framing\n')
                return
            connection.sendall(label.encode('ascii') + b':' + line)


def _managed_initialize(label, *args):
    return label


def _managed_handle(state, connection):
    with connection, connection.makefile('rb') as request:
        line = request.readline(257)
        if not line.endswith(b'\n') or len(line) > 256:
            connection.sendall(b'ERR framing\n')
            return
        connection.sendall(state.encode('ascii') + b':' + line)


def run_managed(initialize, handle):
    """Run this script as a managed worker of a ``ManagedListener``.

    The script is started as ``worker.py --managed FD LABEL [ARGS...]``.
    ``initialize(label, *args)`` must return the application state or raise
    to abort the startup.  ``handle(state, connection)`` then serves one
    accepted TCP connection per call; each call occupies one connection
    slot until it returns and the connection is closed.  Both may be plain
    synchronous functions; connections are served on their own threads.
    """
    if len(sys.argv) < 4 or sys.argv[1] != '--managed':
        sys.stderr.write('usage: %s --managed FD LABEL [ARGS...]\n'
                         % (sys.argv[0] or 'worker.py'))
        sys.exit(2)
    try:
        control = socket.socket(fileno=int(sys.argv[2]))
    except (ValueError, OSError) as exc:
        sys.stderr.write('invalid managed control descriptor: %s\n' % exc)
        sys.exit(2)
    label = sys.argv[3]
    args = sys.argv[4:]
    send_lock = threading.Lock()

    def send_line(text):
        with send_lock:
            control.sendall(text.encode('ascii', 'replace') + b'\n')

    try:
        state = initialize(label, *args)
    except Exception as exc:
        try:
            send_line('INIT-ERR ' + str(exc).replace('\n', ' ')[:200])
        except OSError:
            pass
        sys.exit(1)
    try:
        send_line('READY')
    except OSError:
        sys.exit(1)

    lock = threading.Lock()
    pending = 0
    draining = False

    def maybe_finish():
        with lock:
            done = draining and pending == 0
        if done:
            try:
                control.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def serve_one(cid, connection):
        nonlocal pending
        try:
            handle(state, connection)
        except Exception:
            traceback.print_exc()
        finally:
            try:
                connection.close()
            except OSError:
                pass
            try:
                send_line('DONE %d' % cid)
            except OSError:
                pass
            with lock:
                pending -= 1
            maybe_finish()

    def on_connection(cid, connection):
        nonlocal pending
        with lock:
            pending += 1
        thread = threading.Thread(target=serve_one, args=(cid, connection),
                                  daemon=True)
        thread.start()

    buffered = b''
    received = []
    while True:
        try:
            message, fds, _, _ = socket.recv_fds(control, 4096, 16)
        except OSError:
            break
        if not message and not fds:
            break
        for fd in fds:
            received.append(socket.socket(fileno=fd))
        buffered += message
        while b'\n' in buffered:
            line, buffered = buffered.split(b'\n', 1)
            parts = line.split()
            if not parts:
                continue
            if parts[0] == b'CONN' and len(parts) == 2:
                cid = int(parts[1])
                if received:
                    on_connection(cid, received.pop(0))
                else:
                    # Missing descriptor: release the slot we cannot serve.
                    try:
                        send_line('DONE %d' % cid)
                    except OSError:
                        pass
            elif parts[0] == b'DRAIN':
                with lock:
                    draining = True
                maybe_finish()
    for connection in received:
        connection.close()
    sys.exit(0)


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--managed':
        run_managed(_managed_initialize, _managed_handle)
    else:
        serve(int(sys.argv[1]), sys.argv[2])
