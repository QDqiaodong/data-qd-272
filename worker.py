"""Minimal one-request worker for the inherited listener example."""

import socket
import sys
import threading
import traceback


# Session-mode wire limits (mirrored by activation.SessionListener).
SESSION_MAX_REQUEST = 256       # one request line including its trailing LF
SESSION_MIN_RESPONSE = 1
SESSION_MAX_RESPONSE = 131072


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


def _session_initialize(label, *args):
    return label


def _session_handle(state, request):
    """Default session handler: label-prefixed echo of the raw request."""
    return state.encode('ascii') + b':' + request


def run_session_worker(initialize, handle):
    """Run this script as a session worker of a ``SessionListener``.

    The script is started as ``worker_path.py --session CONTROL_FD LABEL
    [ARGS...]``.  The listener process owns every client TCP connection for
    the whole session and relays LF-framed request bytes over the control
    channel; this process is only the application engine.

    ``initialize(label, *args)`` runs once in the candidate process and must
    return the per-generation application state or raise to abort startup.
    After ``READY`` the listener sends ``REQ cid length`` followed by the
    exact raw request bytes (one LF-terminated line of at most 256 bytes).
    ``handle(state, request)`` runs on a worker thread per request and must
    return the complete response as 1..131072 raw bytes; the listener delivers
    those bytes verbatim on the original client connection in request order.
    An exception or an out-of-range/non-bytes return makes the listener send
    ``ERR handler\\n`` and close just that session.  A ``DRAIN`` line asks the
    generation to exit after the switch; the parent only sends it once every
    request this generation started has concluded.
    """
    if len(sys.argv) < 4 or sys.argv[1] != '--session':
        sys.stderr.write('usage: %s --session FD LABEL [ARGS...]\n'
                         % (sys.argv[0] or 'worker.py'))
        sys.exit(2)
    try:
        control = socket.socket(fileno=int(sys.argv[2]))
    except (ValueError, OSError) as exc:
        sys.stderr.write('invalid session control descriptor: %s\n' % exc)
        sys.exit(2)
    label = sys.argv[3]
    args = sys.argv[4:]
    send_lock = threading.Lock()

    def send_frame(data):
        with send_lock:
            control.sendall(data)

    try:
        state = initialize(label, *args)
    except Exception as exc:
        try:
            send_frame(b'INIT-ERR '
                       + str(exc).replace('\n', ' ')[:200]
                       .encode('ascii', 'replace') + b'\n')
        except OSError:
            pass
        sys.exit(1)
    try:
        send_frame(b'READY\n')
    except OSError:
        sys.exit(1)

    reader = control.makefile('rb')

    def serve_request(cid, request):
        try:
            result = handle(state, request)
            if isinstance(result, (bytes, bytearray, memoryview)):
                payload = bytes(result)
            else:
                raise TypeError('handle must return bytes-like, got %s'
                                % type(result).__name__)
            if not (SESSION_MIN_RESPONSE <= len(payload)
                    <= SESSION_MAX_RESPONSE):
                raise ValueError('response length %d outside %d..%d'
                                 % (len(payload), SESSION_MIN_RESPONSE,
                                    SESSION_MAX_RESPONSE))
            with send_lock:
                control.sendall(b'RESP %d %d\n' % (cid, len(payload)))
                control.sendall(payload)
        except Exception:
            traceback.print_exc()
            try:
                send_frame(b'HERR %d\n' % cid)
            except OSError:
                pass

    while True:
        try:
            line = reader.readline()
        except OSError:
            break
        if not line:
            break
        parts = line.split()
        if not parts:
            continue
        if parts[0] == b'REQ' and len(parts) == 3:
            try:
                cid = int(parts[1])
                length = int(parts[2])
            except ValueError:
                continue
            request = reader.read(length)
            if len(request) != length:
                break
            thread = threading.Thread(
                target=serve_request, args=(cid, request),
                name='session-request-%d' % cid, daemon=True)
            thread.start()
        elif parts[0] == b'DRAIN':
            break
    sys.exit(0)


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--managed':
        run_managed(_managed_initialize, _managed_handle)
    elif len(sys.argv) > 1 and sys.argv[1] == '--session':
        run_session_worker(_session_initialize, _session_handle)
    else:
        serve(int(sys.argv[1]), sys.argv[2])
