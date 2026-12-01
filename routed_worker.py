"""Routing managed worker: classify, wait for a seat, then forward bytes.

Started by ``RoutedListener.replace_router`` as::

    routed_worker.py --managed FD LABEL ROUTES_JSON ROUTE_LIMIT

``ROUTES_JSON`` is the JSON form of the route table (prefixes as hex),
``ROUTE_LIMIT`` the total number of downstream seats shared by both
generations.  This worker never dials on its own initiative: it first
reports ``WAIT`` to the listener, which owns the seat bookkeeping, and
dials only after ``GRANT`` (a seat exists) and ``GO`` (the listener has
recorded the seat).

Lines sent to the listener (ASCII, newline terminated)::

    CLASSIFY cid inspected     a classifying connection holds N bytes now
    WAIT cid route             route decided; waiting for a seat
    CLASSIFIED cid inspected   this connection is no longer classifying
    START cid route attempt    a dial starts (1=primary, 2=fallback)
    RETRY cid                  primary failed; the seat awaits a fallback GO
    REFUSE cid                 no route matched; the listener sends ERR route
    ERR cid                    every dial attempt failed; ERR upstream
    END cid                    the stream is over in both directions; seat free

Lines received from the listener::

    GRANT cid route            a seat was granted: report START, wait for GO
    GO cid attempt             the seat is recorded: the dial may start
    CONN cid                   accepted client descriptor (from the acceptor)
    DRAIN                      hand over to the next generation
"""

import collections
import errno
import json
import selectors
import socket
import sys
import time

from activation import validate_routes

MAX_BUFFER = 4096           # per connection and direction, user-space bytes
MAX_SEGMENT = 1024          # largest single write pulled from a buffer
DIAL_TIMEOUT = 3.0          # seconds to establish a port before fallback

CONTROL = object()


def close_quiet(sock):
    try:
        sock.close()
    except OSError:
        pass


class Classifying:
    """A client connection whose route is not decided yet."""

    __slots__ = ('cid', 'conn', 'buf', 'eof', 'done', 'reported')

    def __init__(self, cid, conn):
        self.cid = cid
        self.conn = conn
        self.buf = bytearray()   # bytes read so far, not yet forwarded
        self.eof = False         # the client closed its write side
        self.done = False        # route decided (refused or handed on)
        self.reported = -1       # inspected count last reported


class Waiting:
    """A connection whose route is known, waiting for or dialing a seat."""

    __slots__ = ('cid', 'conn', 'route', 'buf', 'eof', 'stage', 'attempt',
                 'deadline', 'sock')

    def __init__(self, cid, conn, route, buf, eof):
        self.cid = cid
        self.conn = conn
        self.route = route
        self.buf = buf
        self.eof = eof
        self.stage = 'new'       # new -> granted -> dialing
        self.attempt = 0
        self.deadline = 0.0
        self.sock = None


class Forwarding:
    """A connected stream: client <-> downstream, both directions open."""

    __slots__ = ('cid', 'route', 'conn', 'down', 'to_down', 'down_eof',
                 'to_client', 'client_eof', 'conn_open', 'down_open',
                 'fin_sent', 'client_shut')

    def __init__(self, cid, route, conn, down):
        self.cid = cid
        self.route = route
        self.conn = conn
        self.down = down
        self.to_down = bytearray()
        self.down_eof = False
        self.to_client = bytearray()
        self.client_eof = False
        self.conn_open = True
        self.down_open = True
        self.fin_sent = False
        self.client_shut = False


class Router:
    def __init__(self, control, routes, route_limit):
        self.control = control
        self.routes = routes
        self.route_limit = route_limit
        self.selector = selectors.DefaultSelector()
        self.selector.register(control, selectors.EVENT_READ, CONTROL)
        self.ctrl_buf = b''
        self.fd_queue = collections.deque()
        self.classifying = collections.OrderedDict()   # cid -> Classifying
        self.waiting = collections.OrderedDict()       # cid -> Waiting
        self.forwarding = collections.OrderedDict()    # cid -> Forwarding
        self.draining = False
        self.exiting = False

    # --------------------------------------------------------------- main loop

    def run(self):
        while not self.exiting:
            events = self.selector.select(self.next_timeout())
            for key, mask in events:
                data = key.data
                if data is CONTROL:
                    self.on_control()
                elif data[0] == 'client':
                    self.on_client(data[1])
                else:
                    self.on_downstream(data[1], mask)
            self.housekeeping()
        self._shutdown()

    def next_timeout(self):
        deadlines = [w.deadline for w in self.waiting.values()
                     if w.stage == 'dialing']
        if not deadlines:
            return None
        return max(0.0, min(deadlines) - time.monotonic())

    def housekeeping(self):
        for waiting in list(self.waiting.values()):
            if waiting.stage == 'dialing' and waiting.deadline <= time.monotonic():
                self.fail_attempt(waiting)
        for forward in list(self.forwarding.values()):
            self.push(forward)
        self.update_interests()
        if (self.draining and not self.classifying and not self.waiting
                and not self.forwarding and not self.fd_queue):
            self.exiting = True

    # ---------------------------------------------------------- control channel

    def report(self, text):
        try:
            self.control.sendall(text.encode('ascii') + b'\n')
        except OSError:
            self.exiting = True

    def on_control(self):
        try:
            message, fds, _, _ = socket.recv_fds(self.control, 4096, 16)
        except BlockingIOError:
            return
        except OSError:
            self.exiting = True
            return
        if not message and not fds:
            self.exiting = True
            return
        for fd in fds:
            self.fd_queue.append(socket.socket(fileno=fd))
        self.ctrl_buf += message
        while b'\n' in self.ctrl_buf:
            line, self.ctrl_buf = self.ctrl_buf.split(b'\n', 1)
            parts = line.split()
            try:
                if len(parts) == 2 and parts[0] == b'CONN':
                    self.on_conn(int(parts[1]))
                elif len(parts) == 3 and parts[0] == b'GRANT':
                    self.on_grant(int(parts[1]), parts[2].decode('ascii'))
                elif len(parts) == 3 and parts[0] == b'GO':
                    self.on_go(int(parts[1]), int(parts[2]))
                elif parts == [b'DRAIN']:
                    self.draining = True
            except (ValueError, KeyError):
                continue

    def on_conn(self, cid):
        if not self.fd_queue:
            self.report('REFUSE %d' % cid)
            return
        conn = self.fd_queue.popleft()
        conn.setblocking(False)
        state = Classifying(cid, conn)
        self.classifying[cid] = state

    def on_grant(self, cid, route_name):
        waiting = self.waiting.get(cid)
        if waiting is None or waiting.route != route_name or waiting.stage != 'new':
            return
        waiting.stage = 'granted'
        waiting.attempt = 1
        # Retry reports its START itself (the seat already exists); for the
        # primary the listener records the seat before this dial may start.
        self.report('START %d %s 1' % (cid, route_name))

    def on_go(self, cid, attempt):
        waiting = self.waiting.get(cid)
        if waiting is None:
            return
        if attempt == 1 and waiting.stage == 'granted':
            waiting.stage = 'dialing'
            waiting.deadline = time.monotonic() + DIAL_TIMEOUT
            self.start_dial(waiting)
        elif attempt == 2 and waiting.stage == 'retry':
            waiting.stage = 'dialing'
            waiting.deadline = time.monotonic() + DIAL_TIMEOUT
            self.start_dial(waiting)

    # ---------------------------------------------------------------- classify

    def on_client(self, cid):
        state = self.classifying.get(cid)
        if state is not None:
            self.read_client_classifying(state)
            return
        forward = self.forwarding.get(cid)
        if forward is not None:
            self.read_client_forward(forward)

    def read_client_classifying(self, state):
        if state.done:
            return
        if len(state.buf) >= MAX_BUFFER:
            return  # buffer full: backpressure until the route is decided
        try:
            data = state.conn.recv(MAX_BUFFER - len(state.buf))
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            self.refuse(state)
            return
        if not data:
            state.eof = True
        else:
            state.buf += data
        self.report_classify(state)
        if self.resolve(state):
            return

    def report_classify(self, state):
        if len(state.buf) != state.reported:
            state.reported = len(state.buf)
            self.report('CLASSIFY %d %d' % (state.cid, state.reported))

    def longest_complete(self, buf):
        match = None
        for name, route in self.routes.items():
            prefix = route['prefix']
            if len(buf) >= len(prefix) and buf[:len(prefix)] == prefix:
                if match is None or len(prefix) > len(self.routes[match]['prefix']):
                    match = name
        return match

    def longer_possible(self, buf):
        return any(len(prefix) > len(buf) and prefix[:len(buf)] == buf
                   for prefix in (r['prefix'] for r in self.routes.values()))

    def resolve(self, state):
        """Decide the route if no longer prefix can match, or at client EOF."""
        buf = bytes(state.buf)
        match = self.longest_complete(buf)
        if not (state.eof or not self.longer_possible(buf)):
            return False
        self.report_classify(state)
        if match is None:
            self.refuse(state)
        else:
            self.wait_for_seat(state, match)
        return True

    def end_classifying(self, state):
        self.classifying.pop(state.cid, None)
        # Drop the selector interest; a Waiting dial re-registers it later,
        # and a refused client is closed.
        self._unregister(state.conn)
        self.report('CLASSIFIED %d %d' % (state.cid, len(state.buf)))

    def refuse(self, state):
        state.done = True
        self.report('REFUSE %d' % state.cid)
        self.end_classifying(state)
        close_quiet(state.conn)

    def wait_for_seat(self, state, route_name):
        state.done = True
        self.waiting[state.cid] = Waiting(state.cid, state.conn, route_name,
                                          state.buf, state.eof)
        self.end_classifying(state)
        self.report('WAIT %d %s' % (state.cid, route_name))

    # ----------------------------------------------------------------- dialing

    def start_dial(self, waiting):
        route = self.routes[waiting.route]
        port = route['primary'] if waiting.attempt == 1 else route['fallback']
        if port is None:
            self.fail_attempt(waiting)
            return
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setblocking(False)
        try:
            err = sock.connect_ex(('127.0.0.1', port))
        except OSError:
            close_quiet(sock)
            self.fail_attempt(waiting)
            return
        if err not in (0, errno.EINPROGRESS, errno.EWOULDBLOCK, errno.EALREADY):
            close_quiet(sock)
            self.fail_attempt(waiting)
            return
        waiting.sock = sock
        self.selector.register(sock, selectors.EVENT_WRITE,
                               ('down', waiting.cid, waiting.attempt))
        if err == 0:
            self.complete_dial(waiting)

    def on_downstream(self, cid, mask):
        waiting = self.waiting.get(cid)
        if waiting is not None:
            if waiting.stage == 'dialing' and waiting.sock is not None:
                self.check_dial(waiting)
            return
        forward = self.forwarding.get(cid)
        if forward is not None:
            self.on_down_forward(forward, mask)

    def check_dial(self, waiting):
        sock = waiting.sock
        try:
            err = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
        except OSError:
            err = errno.EIO
        if err == 0:
            self.complete_dial(waiting)
        else:
            self.fail_attempt(waiting)

    def complete_dial(self, waiting):
        sock = waiting.sock
        waiting.sock = None
        self.waiting.pop(waiting.cid, None)
        self._unregister(sock)
        sock.setblocking(False)
        forward = Forwarding(waiting.cid, waiting.route, waiting.conn, sock)
        forward.to_down = waiting.buf
        forward.client_eof = waiting.eof
        self.forwarding[waiting.cid] = forward
        self._interest(sock, selectors.EVENT_READ, ('down', waiting.cid))
        self._interest(waiting.conn, selectors.EVENT_READ,
                       ('client', waiting.cid))
        self.push(forward)

    def fail_attempt(self, waiting):
        if waiting.sock is not None:
            self._unregister(waiting.sock)
            close_quiet(waiting.sock)
            waiting.sock = None
        route = self.routes[waiting.route]
        if waiting.attempt == 1 and route['fallback'] is not None:
            # Keep the seat; the listener acknowledges with GO 2.
            waiting.attempt = 2
            waiting.stage = 'retry'
            self.report('RETRY %d' % waiting.cid)
            return
        self.waiting.pop(waiting.cid, None)
        close_quiet(waiting.conn)
        self.report('ERR %d' % waiting.cid)

    # -------------------------------------------------------------- forwarding

    def push(self, forward):
        """Write as much as both sockets accept, in order, both directions."""
        while True:
            progressed = False
            if forward.to_down and forward.down_open:
                try:
                    sent = forward.down.send(forward.to_down[:MAX_SEGMENT])
                    del forward.to_down[:sent]
                    if sent:
                        progressed = True
                except (BlockingIOError, InterruptedError):
                    pass
                except OSError:
                    self.finish_forward(forward)
                    return
            if forward.to_client and forward.conn_open:
                try:
                    sent = forward.conn.send(forward.to_client[:MAX_SEGMENT])
                    del forward.to_client[:sent]
                    if sent:
                        progressed = True
                except (BlockingIOError, InterruptedError):
                    pass
                except OSError:
                    self.finish_forward(forward)
                    return
            if not progressed:
                break
        self.maybe_finish(forward)

    def maybe_finish(self, forward):
        # The forward EOF goes out only once every byte reached the downstream.
        if (forward.client_eof and not forward.to_down and forward.down_open
                and not forward.fin_sent):
            try:
                forward.down.shutdown(socket.SHUT_WR)
                forward.fin_sent = True
            except OSError:
                self.finish_forward(forward)
                return
        # The reverse EOF goes out only once every byte reached the client.
        if (forward.down_eof and not forward.to_client and forward.conn_open
                and not forward.client_shut):
            try:
                forward.conn.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            forward.client_shut = True
        if (forward.fin_sent and forward.client_shut
                and not forward.to_down and not forward.to_client):
            self.finish_forward(forward)

    def read_client_forward(self, forward):
        if forward.client_eof or not forward.conn_open:
            return
        room = MAX_BUFFER - len(forward.to_down)
        if room <= 0:
            return
        try:
            data = forward.conn.recv(room)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            self.finish_forward(forward)
            return
        if not data:
            forward.client_eof = True
        else:
            forward.to_down += data
        self.push(forward)

    def on_down_forward(self, forward, mask):
        if mask & selectors.EVENT_READ and not forward.down_eof:
            room = MAX_BUFFER - len(forward.to_client)
            if room > 0:
                try:
                    data = forward.down.recv(room)
                except (BlockingIOError, InterruptedError):
                    data = None
                except OSError:
                    self.finish_forward(forward)
                    return
                if data == b'':
                    # The downstream finished its write direction only; the
                    # forward direction may still carry pending client bytes.
                    forward.down_eof = True
                elif data:
                    forward.to_client += data
        self.push(forward)

    def finish_forward(self, forward):
        self.forwarding.pop(forward.cid, None)
        for sock in (forward.conn, forward.down):
            self._unregister(sock)
            close_quiet(sock)
        self.report('END %d' % forward.cid)

    # --------------------------------------------------------------- interests

    def update_interests(self):
        for cid, forward in self.forwarding.items():
            want = 0
            if not forward.client_eof and len(forward.to_down) < MAX_BUFFER:
                want |= selectors.EVENT_READ
            if forward.to_client:
                want |= selectors.EVENT_WRITE
            self._interest(forward.conn, want, ('client', cid))
            want = 0
            # Reverse backpressure: stop reading the downstream once 4096
            # bytes await the client, so neither buffer grows past the limit.
            if not forward.down_eof and len(forward.to_client) < MAX_BUFFER:
                want |= selectors.EVENT_READ
            if forward.to_down:
                want |= selectors.EVENT_WRITE
            self._interest(forward.down, want, ('down', cid))
        for state in self.classifying.values():
            want = selectors.EVENT_READ
            if len(state.buf) >= MAX_BUFFER and not state.eof:
                want = 0
            self._interest(state.conn, want, ('client', state.cid))

    def _interest(self, sock, want, data):
        try:
            self.selector.get_key(sock)
        except KeyError:
            if want:
                self.selector.register(sock, want, data)
            return
        if want:
            self.selector.modify(sock, want, data)
        else:
            self._unregister(sock)

    def _unregister(self, sock):
        try:
            self.selector.unregister(sock)
        except (KeyError, OSError):
            pass

    # ----------------------------------------------------------------- cleanup

    def _shutdown(self):
        for forward in list(self.forwarding.values()):
            close_quiet(forward.conn)
            close_quiet(forward.down)
        for waiting in list(self.waiting.values()):
            if waiting.sock is not None:
                close_quiet(waiting.sock)
            close_quiet(waiting.conn)
        for state in list(self.classifying.values()):
            close_quiet(state.conn)
        while self.fd_queue:
            close_quiet(self.fd_queue.popleft())


def _load_routes(raw):
    routes = {}
    for name, spec in raw.items():
        prefix = spec['prefix']
        if isinstance(prefix, str):
            prefix = bytes.fromhex(prefix)
        routes[name] = {'prefix': prefix,
                        'primary': spec['primary'],
                        'fallback': spec.get('fallback'),
                        'reserved': spec['reserved']}
    return routes


def main(argv):
    if len(argv) < 6 or argv[1] != '--managed':
        sys.stderr.write('usage: routed_worker.py --managed FD LABEL '
                         'ROUTES_JSON ROUTE_LIMIT\n')
        return 2
    try:
        control = socket.socket(fileno=int(argv[2]))
    except (ValueError, OSError) as exc:
        sys.stderr.write('invalid managed control descriptor: %s\n' % exc)
        return 2
    try:
        raw = json.loads(argv[4])
        route_limit = int(argv[5])
        if not isinstance(raw, dict):
            raise ValueError('routes must be a JSON object')
        routes = _load_routes(raw)
        validate_routes({name: {'prefix': spec['prefix'],
                                'primary': spec['primary'],
                                'reserved': spec['reserved'],
                                **({'fallback': spec['fallback']}
                                   if spec.get('fallback') is not None else {})}
                         for name, spec in routes.items()}, route_limit)
    except Exception as exc:  # startup failures are reported, never silent
        try:
            control.sendall(('INIT-ERR ' + str(exc).replace('\n', ' ')[:200]
                             + '\n').encode('ascii', 'replace'))
        except OSError:
            pass
        return 1
    router = Router(control, routes, route_limit)
    router.report('READY')
    if router.exiting:
        return 1
    router.run()
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
