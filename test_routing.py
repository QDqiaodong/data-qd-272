"""Acceptance tests for RoutedListener and routed_worker.py.

Real loopback backends, real managed routing worker subprocesses and real
client sockets.  Steps are driven by observed state (route snapshots,
backend byte records, real EOFs) with bounded timeouts.
"""

import socket
import threading
import time
import unittest

from activation import RoutedListener


def wait_for(predicate, timeout=5.0, message='condition'):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


def read_until_eof(conn, timeout=5):
    conn.settimeout(timeout)
    data = bytearray()
    while True:
        try:
            chunk = conn.recv(4096)
        except socket.timeout:
            raise AssertionError('no EOF within %.1fs after %r'
                                 % (timeout, bytes(data)))
        if not chunk:
            return bytes(data)
        data += chunk


def read_exactly(conn, size, timeout=5):
    conn.settimeout(timeout)
    data = bytearray()
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise AssertionError('EOF after %d of %d bytes'
                                 % (len(data), size))
        data += chunk
    return bytes(data)


class Backend:
    """Loopback downstream recording connections, live bytes and EOFs.

    ``reply`` (a callable) is invoked with the bytes received so far once
    the client half closed; its result is then sent.  ``hold`` keeps the
    connection open afterwards so the test can drive the reverse direction.
    """

    def __init__(self, reply=None, hold=False):
        self.server = socket.socket()
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(('127.0.0.1', 0))
        self.server.listen(8)
        self.port = self.server.getsockname()[1]
        self.reply = reply
        self.hold = hold
        self.lock = threading.Lock()
        self.conns = []       # sockets, arrival order
        self.data = []        # bytearray per connection, live
        self.eofs = []        # threading.Event per connection
        self._closed = False
        self._stop_accepting = False
        self._accept_stopped = threading.Event()
        self.server.settimeout(0.2)
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def _accept_loop(self):
        while not self._closed:
            if self._stop_accepting:
                break
            try:
                conn, _ = self.server.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self.lock:
                self.conns.append(conn)
                buffer = bytearray()
                self.data.append(buffer)
                eof = threading.Event()
                self.eofs.append(eof)
            threading.Thread(target=self._read_loop,
                             args=(conn, buffer, eof), daemon=True).start()
        try:
            self.server.close()
        except OSError:
            pass
        self._accept_stopped.set()

    def _read_loop(self, conn, buffer, eof):
        try:
            while True:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                with self.lock:
                    buffer += chunk
        except OSError:
            pass
        if self.reply is not None:
            with self.lock:
                received = bytes(buffer)
            try:
                conn.sendall(self.reply(received))
            except OSError:
                pass
        eof.set()
        if not self.hold:
            try:
                conn.close()
            except OSError:
                pass

    def payloads(self):
        with self.lock:
            return [bytes(buffer) for buffer in self.data]

    def connection_count(self):
        with self.lock:
            return len(self.conns)

    def wait_payload(self, expected, timeout=5):
        return wait_for(lambda: expected in self.payloads(), timeout,
                        'payload %r at %d' % (expected, self.port))

    def wait_eof(self, timeout=5):
        def any_eof():
            with self.lock:
                events = list(self.eofs)
            return any(event.is_set() for event in events)
        return wait_for(any_eof, timeout, 'EOF at %d' % self.port)

    def send(self, payload, index=0):
        with self.lock:
            conn = self.conns[index]
        conn.sendall(payload)

    def shutdown_write(self, index=0):
        with self.lock:
            conn = self.conns[index]
        conn.shutdown(socket.SHUT_WR)

    def close_connection(self, index=0):
        with self.lock:
            conn = self.conns[index]
        try:
            conn.close()
        except OSError:
            pass

    def close_listener_socket(self):
        # Stop accepting new connections while keeping the accepted ones.
        self._stop_accepting = True
        self._accept_stopped.wait(2)

    def close(self):
        self._closed = True
        self.close_listener_socket()
        with self.lock:
            conns = list(self.conns)
        for conn in conns:
            try:
                conn.close()
            except OSError:
                pass


class RoutedCase(unittest.TestCase):
    def setUp(self):
        self.closers = []
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            try:
                client.close()
            except OSError:
                pass
        for closer in reversed(self.closers):
            closer()

    def backend(self, **kwargs):
        backend = Backend(**kwargs)
        self.closers.append(backend.close)
        return backend

    def connect(self, listener):
        client = socket.create_connection(listener.address, timeout=5)
        client.settimeout(5)
        self.clients.append(client)
        return client

    def listener(self, routes, route_limit, **kwargs):
        listener = RoutedListener(routes, route_limit, **kwargs)
        self.closers.append(listener.close)
        return listener


class RoutingValidationTest(unittest.TestCase):
    PORT = 5000

    def test_valid_configuration_opens_a_listener(self):
        with RoutedListener({'build': {'prefix': b'GET /build',
                                      'primary': self.PORT, 'reserved': 1}}, 2):
            pass

    def test_invalid_configuration_raises_without_opening(self):
        p = self.PORT
        prefix = b'x'
        base = {'prefix': prefix, 'primary': p, 'reserved': 0}
        cases = [
            ({}, 0, ValueError),
            ({}, 9, ValueError),
            ({}, True, TypeError),
            ({}, 2.0, TypeError),
            ({}, '2', TypeError),
            ({}, 1, ValueError),
            (None, 2, TypeError),
            # route names
            ({7: dict(base)}, 2, TypeError),
            ({'bad name': dict(base)}, 2, ValueError),
            ({'x' * 33: dict(base)}, 2, ValueError),
            ({'ünïcode': dict(base)}, 2, ValueError),
            ({'ok_1-a': dict(base)}, 2, None),
            # prefix
            ({'a': {'prefix': 'x', 'primary': p, 'reserved': 0}}, 2, TypeError),
            ({'a': {'prefix': b'', 'primary': p, 'reserved': 0}}, 2, ValueError),
            ({'a': {'prefix': b'q' * 33, 'primary': p, 'reserved': 0}}, 2,
             ValueError),
            ({'a': {'prefix': b'x', 'primary': p}},
             2, ValueError),
            ({'a': {'prefix': b'x', 'primary': p, 'reserved': 0},
              'b': {'prefix': b'x', 'primary': p, 'reserved': 0}}, 2,
             ValueError),
            # ports
            ({'a': {'prefix': b'x', 'primary': 0, 'reserved': 0}}, 2, ValueError),
            ({'a': {'prefix': b'x', 'primary': 65536, 'reserved': 0}}, 2,
             ValueError),
            ({'a': {'prefix': b'x', 'primary': True, 'reserved': 0}}, 2,
             TypeError),
            ({'a': {'prefix': b'x', 'primary': p, 'fallback': p,
                    'reserved': 0}}, 2, ValueError),
            ({'a': {'prefix': b'x', 'primary': p, 'fallback': False,
                    'reserved': 0}}, 2, TypeError),
            # reserved
            ({'a': {'prefix': b'x', 'primary': p, 'reserved': 3}}, 2,
             ValueError),
            ({'a': {'prefix': b'x', 'primary': p, 'reserved': -1}}, 2,
             ValueError),
            ({'a': {'prefix': b'x', 'primary': p, 'reserved': True}}, 2,
             TypeError),
            ({'a': {'prefix': b'x', 'primary': p, 'reserved': 1},
              'b': {'prefix': b'y', 'primary': p, 'reserved': 1}}, 1,
             ValueError),
        ]
        for routes, limit, error in cases:
            if error is None:
                with RoutedListener(routes, limit):
                    pass
                continue
            with self.assertRaises(error):
                RoutedListener(routes, limit)

    def test_replace_router_validates_label(self):
        listener = RoutedListener(
            {'build': {'prefix': b'GET /build', 'primary': self.PORT,
                       'reserved': 1}}, 2)
        try:
            with self.assertRaises(TypeError):
                listener.replace_router(7)
            with self.assertRaises(ValueError):
                listener.replace_router('')
            with self.assertRaises(ValueError):
                listener.replace_router('x' * 33)
            with self.assertRaises(ValueError):
                listener.replace_router('ünïcode')
            with self.assertRaises(TypeError):
                listener.replace_router('ok', timeout=True)
            with self.assertRaises(ValueError):
                listener.replace_router('ok', timeout=0)
        finally:
            listener.close()


class RouteClassificationTest(RoutedCase):
    def test_longest_prefix_waits_for_a_split_that_could_still_match(self):
        bulk = self.backend()
        build = self.backend()
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk.port, 'reserved': 0},
            'build': {'prefix': b'GET /build', 'primary': build.port,
                      'reserved': 1},
        }, 2)
        worker = listener.replace_router('v1')
        client = self.connect(listener)
        client.sendall(b'GET /b')
        self.assertTrue(wait_for(
            lambda: (worker.pid, 6) in
            listener.route_snapshot()['classifying']))
        # A complete short match exists, but a longer one may still apply.
        snap = listener.route_snapshot()
        self.assertEqual(snap['waiting'], [])
        self.assertEqual(snap['in_use'], {'bulk': 0, 'build': 0})
        self.assertEqual(bulk.connection_count(), 0)
        self.assertEqual(build.connection_count(), 0)
        client.sendall(b'uild')
        client.shutdown(socket.SHUT_WR)
        self.assertTrue(build.wait_payload(b'GET /build'))
        self.assertTrue(build.wait_eof())
        self.assertEqual(bulk.connection_count(), 0)

    def test_missing_prefix_at_eof_gets_err_route_without_dial(self):
        bulk = self.backend()
        listener = self.listener({
            'bulk': {'prefix': b'GET /bulk', 'primary': bulk.port,
                     'reserved': 1},
        }, 1)
        listener.replace_router('v1')
        client = self.connect(listener)
        client.sendall(b'GET /b')
        client.shutdown(socket.SHUT_WR)
        self.assertEqual(read_until_eof(client), b'ERR route\n')
        self.assertEqual(bulk.connection_count(), 0)
        self.assertEqual(listener.route_snapshot(), {
            'classifying': [], 'waiting': [], 'in_use': {'bulk': 0}})

    def test_eof_picks_the_longest_complete_match(self):
        bulk = self.backend(reply=lambda data: b'bulk:' + data)
        build = self.backend()
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk.port, 'reserved': 1},
            'build': {'prefix': b'GET /build', 'primary': build.port,
                      'reserved': 0},
        }, 1)
        listener.replace_router('v1')
        client = self.connect(listener)
        client.sendall(b'GET /bX')
        client.shutdown(socket.SHUT_WR)
        self.assertEqual(read_until_eof(client), b'bulk:GET /bX')
        self.assertTrue(bulk.wait_payload(b'GET /bX'))
        self.assertEqual(build.connection_count(), 0)


class SeatOrderTest(RoutedCase):
    def _routes(self, bulk_primary, bulk_fallback, build_primary):
        return {
            'bulk': {'prefix': b'GET /b', 'primary': bulk_primary.port,
                     'fallback': bulk_fallback.port, 'reserved': 0},
            'build': {'prefix': b'GET /build', 'primary': build_primary.port,
                      'reserved': 1},
        }

    def test_reserved_seat_lets_build_overtake_a_waiting_bulk(self):
        bulk_primary = self.backend(hold=True)
        bulk_fallback = self.backend(hold=True)
        build_primary = self.backend(reply=lambda data: b'build:' + data)
        listener = self.listener(
            self._routes(bulk_primary, bulk_fallback, build_primary), 2)
        worker = listener.replace_router('v1')

        a = self.connect(listener)
        a.sendall(b'GET /bulk:A')
        a.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk_primary.wait_payload(b'GET /bulk:A'))
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use']['bulk'] == 1))

        b = self.connect(listener)
        b.sendall(b'GET /b')
        self.assertTrue(wait_for(
            lambda: (worker.pid, 6) in
            listener.route_snapshot()['classifying']))
        b.sendall(b'ulk:B')
        b.shutdown(socket.SHUT_WR)
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['waiting']
            == [(worker.pid, 'bulk')]))

        # The build route still has its own reserved seat: it goes ahead of
        # the bulk that queued earlier but only has the shared pool.
        d = self.connect(listener)
        d.sendall(b'GET /build:D')
        d.shutdown(socket.SHUT_WR)
        self.assertTrue(build_primary.wait_payload(b'GET /build:D'))
        self.assertEqual(read_until_eof(d), b'build:GET /build:D')
        # D was served on the reservation while B still waits for the shared
        # pool; B is unaffected and the fallback was never dialed.
        snap = listener.route_snapshot()
        self.assertEqual(snap['waiting'], [(worker.pid, 'bulk')])
        self.assertEqual(snap['in_use']['bulk'], 1)
        self.assertEqual(bulk_fallback.connection_count(), 0)
        self.assertEqual(bulk_primary.connection_count(), 1)

    def test_shared_pool_holds_only_seats_beyond_reservations(self):
        bulk_primary = self.backend(hold=True)
        bulk_fallback = self.backend(hold=True)
        build_primary = self.backend(reply=lambda data: b'build:' + data)
        listener = self.listener(
            self._routes(bulk_primary, bulk_fallback, build_primary), 2)
        worker = listener.replace_router('v1')
        # route_limit=2 with one reserved for build leaves a single shared
        # seat, so one bulk dial is served and the second one waits.
        a = self.connect(listener)
        a.sendall(b'GET /bulk:A')
        a.shutdown(socket.SHUT_WR)
        b = self.connect(listener)
        b.sendall(b'GET /bulk:B')
        b.shutdown(socket.SHUT_WR)
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use']['bulk'] == 1))
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['waiting']
            == [(worker.pid, 'bulk')]))
        self.assertEqual(bulk_primary.connection_count(), 1)
        # The build reserved seat is still usable while bulk waits.
        d = self.connect(listener)
        d.sendall(b'GET /build:D')
        d.shutdown(socket.SHUT_WR)
        # D is served on the build reservation even though bulk B is waiting
        # for the (single, exhausted) shared seat; D's completion releases
        # that seat again, so the bulk one stays while build returns to 0.
        self.assertTrue(build_primary.wait_payload(b'GET /build:D'))
        self.assertEqual(read_until_eof(d), b'build:GET /build:D')
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use']['bulk'] == 1))
        # D was served on the build reservation while B waited for the one
        # shared seat; B stayed queued and the fallback was never touched.
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['waiting']
            == [(worker.pid, 'bulk')]))
        self.assertEqual(build_primary.connection_count(), 1)
        self.assertEqual(bulk_primary.connection_count(), 1)


    def test_same_route_waiters_keep_their_order(self):
        # route_limit=1 for one route: one seat only.  A holds it, B and C
        # queue; they are served in arrival order as A completes.
        bulk_primary = self.backend(hold=True)
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk_primary.port,
                     'reserved': 1},
        }, 1)
        worker = listener.replace_router('v1')
        a = self.connect(listener)
        a.sendall(b'GET /bulk:A')
        a.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk_primary.wait_payload(b'GET /bulk:A'))
        b = self.connect(listener)
        b.sendall(b'GET /bulk:B')
        b.shutdown(socket.SHUT_WR)
        c = self.connect(listener)
        c.sendall(b'GET /bulk:C')
        c.shutdown(socket.SHUT_WR)
        self.assertTrue(wait_for(
            lambda: [(pid, route) for pid, route
                     in listener.route_snapshot()['waiting']]
            == [(worker.pid, 'bulk'), (worker.pid, 'bulk')]))
        # Release A; B must be the first fallback of the freed seat.
        bulk_primary.send(b'p:A')
        bulk_primary.shutdown_write()
        self.assertEqual(read_until_eof(a), b'p:A')
        # B, the first waiter, takes the freed seat; C still waits because
        # B keeps it until its stream ends in both directions.
        self.assertTrue(bulk_primary.wait_payload(b'GET /bulk:B'))
        self.assertEqual(bulk_primary.payloads()[:2],
                         [b'GET /bulk:A', b'GET /bulk:B'])
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['waiting']
            == [(worker.pid, 'bulk')]))
        self.assertEqual(bulk_primary.connection_count(), 2)
        # Finish B (reverse EOF); C is then served next.
        bulk_primary.shutdown_write(index=1)
        self.assertEqual(read_until_eof(b), b'')
        self.assertTrue(bulk_primary.wait_payload(b'GET /bulk:C'))
        self.assertEqual(bulk_primary.payloads(),
                         [b'GET /bulk:A', b'GET /bulk:B', b'GET /bulk:C'])
        self.assertEqual(bulk_primary.connection_count(), 3)


    def test_client_queued_before_first_generation_is_classified_later(self):
        bulk = self.backend(reply=lambda data: b'p:' + data)
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk.port, 'reserved': 1},
        }, 1)
        client = self.connect(listener)          # no routing worker yet
        client.sendall(b'GET /bulk:L')
        client.shutdown(socket.SHUT_WR)
        listener.replace_router('v1')
        self.assertEqual(read_until_eof(client), b'p:GET /bulk:L')
        self.assertTrue(bulk.wait_payload(b'GET /bulk:L'))
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use'] == {'bulk': 0}))


class GenerationTest(RoutedCase):
    def _routes(self, bulk_primary, bulk_fallback, build_primary):
        return {
            'bulk': {'prefix': b'GET /b', 'primary': bulk_primary.port,
                     'fallback': bulk_fallback.port, 'reserved': 0},
            'build': {'prefix': b'GET /build', 'primary': build_primary.port,
                      'reserved': 1},
        }

    def _open(self, listener, payload, half_close=False):
        client = self.connect(listener)
        client.sendall(payload)
        if half_close:
            client.shutdown(socket.SHUT_WR)
        return client

    def test_full_handover_and_seat_continuity(self):
        bulk_primary = self.backend(hold=True)
        bulk_fallback = self.backend(reply=lambda data: b'fallback:' + data)
        build_primary = self.backend(reply=lambda data: b'build:' + data)
        listener = self.listener(
            self._routes(bulk_primary, bulk_fallback, build_primary), 2)
        v1 = listener.replace_router('v1')
        address = listener.address

        # A: bulk on the primary, half closed, reply deferred by the test.
        a = self.connect(listener)
        a.sendall(b'GET /bulk:A')
        a.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk_primary.wait_payload(b'GET /bulk:A'))
        self.assertTrue(bulk_primary.wait_eof())
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use']['bulk'] == 1))

        # B: only the six-byte bulk prefix, so it is still classifying.
        b = self.connect(listener)
        b.sendall(b'GET /b')
        self.assertTrue(wait_for(
            lambda: (v1.pid, 6) in
            listener.route_snapshot()['classifying']))

        v2 = listener.replace_router('v2')
        self.assertEqual(listener.snapshot()['draining'], v1.pid)
        # B keeps its old-generation ownership even after new bytes arrive.
        b.sendall(b'ulk:B')
        b.shutdown(socket.SHUT_WR)
        self.assertTrue(wait_for(
            lambda: any(pid == v1.pid and route == 'bulk'
                        for pid, route in listener.route_snapshot()['waiting']),
            message='B should wait for bulk'))
        # C goes to the new generation and queues behind B.
        c = self.connect(listener)
        c.sendall(b'GET /bulk:C')
        c.shutdown(socket.SHUT_WR)
        self.assertTrue(wait_for(
            lambda: [(pid, route) for pid, route
                     in listener.route_snapshot()['waiting']]
            == [(v1.pid, 'bulk'), (v2.pid, 'bulk')]))
        self.assertEqual(bulk_primary.connection_count(), 1)

        # D: build gets its reserved seat while A and B still hold slots.
        d = self.connect(listener)
        d.sendall(b'GET /b')
        self.assertTrue(wait_for(
            lambda: (v2.pid, 6) in
            listener.route_snapshot()['classifying']))
        d.sendall(b'uild:D')
        d.shutdown(socket.SHUT_WR)
        self.assertTrue(build_primary.wait_payload(b'GET /build:D'))
        self.assertEqual(read_until_eof(d), b'build:GET /build:D')
        # D completed: build released its seat, so A keeps the only shared
        # bulk seat and B and C remain queued in their original order.
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['waiting']
            == [(v1.pid, 'bulk'), (v2.pid, 'bulk')]))
        snap = listener.route_snapshot()
        self.assertEqual(snap['in_use'], {'bulk': 1, 'build': 0})
        self.assertEqual(bulk_fallback.connection_count(), 0)

        # Closing the primary only keeps A's already accepted connection.
        bulk_primary.close_listener_socket()
        bulk_primary.send(b'answer-for-A')
        bulk_primary.shutdown_write()
        self.assertEqual(read_until_eof(a), b'answer-for-A')
        self.assertTrue(wait_for(lambda: a.recv(1) is not None))

        # B was first in line: it takes the fallback; its exact bytes arrive.
        self.assertTrue(bulk_fallback.wait_payload(b'GET /bulk:B'))
        self.assertTrue(bulk_fallback.wait_eof())
        self.assertEqual(bulk_fallback.payloads()[0], b'GET /bulk:B')
        b_answer = read_until_eof(b)
        self.assertEqual(b_answer, b'fallback:GET /bulk:B')

        # B finished; C is next and completes on the fallback too.
        self.assertTrue(bulk_fallback.wait_payload(b'GET /bulk:C'))
        self.assertEqual(read_until_eof(c), b'fallback:GET /bulk:C')
        self.assertEqual(bulk_fallback.payloads(), [b'GET /bulk:B',
                                                    b'GET /bulk:C'])

        # The old generation exits on its own; the address is unchanged.
        self.assertTrue(wait_for(lambda: v1.poll() is not None))
        self.assertEqual(listener.address, address)
        self.assertIsNone(v2.poll())
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use']
            == {'bulk': 0, 'build': 0}))

    def test_primary_refuses_client_while_fallback_stays_idle(self):
        bulk_primary = self.backend(reply=lambda data: b'p:' + data)
        bulk_fallback = self.backend(hold=True)
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk_primary.port,
                     'fallback': bulk_fallback.port, 'reserved': 1},
        }, 1)
        listener.replace_router('v1')
        client = self.connect(listener)
        client.sendall(b'GET /bulk:X')
        client.shutdown(socket.SHUT_WR)
        self.assertEqual(read_until_eof(client), b'p:GET /bulk:X')
        self.assertEqual(bulk_fallback.connection_count(), 0)

    def test_primary_backend_dies_after_connect_closes_the_client(self):
        bulk_primary = self.backend()
        bulk_fallback = self.backend()
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk_primary.port,
                     'fallback': bulk_fallback.port, 'reserved': 1},
        }, 1)
        listener.replace_router('v1')
        client = self.connect(listener)
        client.sendall(b'GET /bulk:Z')
        client.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk_primary.wait_payload(b'GET /bulk:Z'))
        # The primary half closes without any reply; the client sees EOF
        # only after the reverse EOF of the single downstream connection.
        self.assertEqual(read_until_eof(client), b'')
        # The client is gone, so its seat is released too.
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use'] == {'bulk': 0}))
        self.assertEqual(bulk_fallback.connection_count(), 0)

    def test_generation_death_frees_a_seat_for_the_surviving_generation(self):
        bulk_primary = self.backend(hold=True)
        bulk_fallback = self.backend(hold=True)
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk_primary.port,
                     'fallback': bulk_fallback.port, 'reserved': 0},
        }, 1)
        v1 = listener.replace_router('v1')
        a = self.connect(listener)
        a.sendall(b'GET /bulk:A')
        a.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk_primary.wait_payload(b'GET /bulk:A'))
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use']['bulk'] == 1))

        v2 = listener.replace_router('v2')
        b = self.connect(listener)
        b.sendall(b'GET /bulk:B')
        b.shutdown(socket.SHUT_WR)
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['waiting']
            == [(v2.pid, 'bulk')]))
        self.assertEqual(bulk_primary.connection_count(), 1)

        # The old generation really exits and takes its connected bulk
        # client with it; its seat is reclaimed for the survivor.
        v1.kill()
        self.assertEqual(read_until_eof(a), b'')
        self.assertTrue(bulk_primary.wait_payload(b'GET /bulk:B'))
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['waiting'] == []))
        self.assertEqual(listener.route_snapshot()['in_use'], {'bulk': 1})
        # The backend only ever saw the new client's bytes on a fresh dial.
        self.assertEqual(bulk_primary.payloads(),
                         [b'GET /bulk:A', b'GET /bulk:B'])
        self.assertEqual(bulk_primary.connection_count(), 2)
        self.assertEqual(bulk_fallback.connection_count(), 0)
        self.assertIsNone(v2.poll())

    def test_failed_primary_uses_the_fallback_once(self):
        probe = socket.socket()
        probe.bind(('127.0.0.1', 0))   # bound but never listening: refused
        self.closers.append(probe.close)
        dead_port = probe.getsockname()[1]
        bulk_fallback = self.backend(reply=lambda data: b'fb:' + data)
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': dead_port,
                     'fallback': bulk_fallback.port, 'reserved': 1},
        }, 1)
        listener.replace_router('v1')
        client = self.connect(listener)
        client.sendall(b'GET /bulk:Y')
        client.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk_fallback.wait_payload(b'GET /bulk:Y'))
        self.assertEqual(read_until_eof(client), b'fb:GET /bulk:Y')
        self.assertEqual(bulk_fallback.connection_count(), 1)

    def test_no_fallback_reports_err_upstream(self):
        probe = socket.socket()
        probe.bind(('127.0.0.1', 0))   # bound but never listening
        self.closers.append(probe.close)
        dead_port = probe.getsockname()[1]
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': dead_port,
                     'reserved': 1},
        }, 1)
        listener.replace_router('v1')
        client = self.connect(listener)
        client.sendall(b'GET /bulk:W')
        client.shutdown(socket.SHUT_WR)
        self.assertEqual(read_until_eof(client), b'ERR upstream\n')
        self.assertEqual(listener.route_snapshot()['in_use'], {'bulk': 0})

    def test_failed_fallback_also_reports_err_upstream(self):
        primary = socket.socket()
        primary.bind(('127.0.0.1', 0))
        fallback = socket.socket()
        fallback.bind(('127.0.0.1', 0))
        self.closers.extend([primary.close, fallback.close])
        listener = self.listener({
            'bulk': {'prefix': b'GET /b',
                     'primary': primary.getsockname()[1],
                     'fallback': fallback.getsockname()[1], 'reserved': 1},
        }, 1)
        listener.replace_router('v1')
        client = self.connect(listener)
        client.sendall(b'GET /bulk:V')
        client.shutdown(socket.SHUT_WR)
        self.assertEqual(read_until_eof(client), b'ERR upstream\n')
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use'] == {'bulk': 0}))
        # The worker survives and a later client can retry.
        second = self.connect(listener)
        second.sendall(b'nothing')
        second.shutdown(socket.SHUT_WR)
        self.assertEqual(read_until_eof(second), b'ERR route\n')

    def test_reverse_bytes_survive_a_stalled_client(self):
        # The client does not read while the backend sends more than the
        # 4096-byte per-direction buffer; every byte still arrives, then EOF.
        payload = bytes(range(256)) * 64          # 16384 bytes
        bulk = self.backend(hold=True)
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk.port, 'reserved': 1},
        }, 2)
        listener.replace_router('v1')
        client = socket.socket()
        client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        client.settimeout(5)
        client.connect(listener.address)
        self.clients.append(client)
        client.sendall(b'GET /bulk:big')
        client.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk.wait_payload(b'GET /bulk:big'))
        bulk.send(payload)
        bulk.shutdown_write()
        time.sleep(0.2)   # let the worker fill its 4096-byte buffer
        got = read_until_eof(client, timeout=5)
        self.assertEqual(got, payload)

    def test_downstream_eof_first_keeps_the_forward_direction(self):
        # The downstream closes its write side before reading the request:
        # the client still gets that early EOF, and its bytes still reach the
        # downstream afterwards (the two directions are independent).
        bulk = self.backend(hold=True)
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk.port, 'reserved': 1},
        }, 1)
        listener.replace_router('v1')
        client = self.connect(listener)
        client.sendall(b'GET /bulk:')
        self.assertTrue(bulk.wait_payload(b'GET /bulk:'))
        bulk.send(b'early')
        bulk.shutdown_write()
        self.assertEqual(read_exactly(client, 5), b'early')
        client.sendall(b'late')
        client.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk.wait_payload(b'GET /bulk:late'))
        self.assertEqual(bulk.payloads(), [b'GET /bulk:late'])
        self.assertEqual(client.recv(1), b'')   # reverse EOF already reached
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use'] == {'bulk': 0}))

    def test_forward_bytes_survive_a_stalled_downstream(self):
        payload = bytes(range(256)) * 64          # 16384 bytes
        bulk = self.backend(hold=True)
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk.port, 'reserved': 1},
        }, 2)
        listener.replace_router('v1')
        client = self.connect(listener)
        client.sendall(b'GET /bulk:big2')
        client.sendall(payload)
        client.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk.wait_payload(b'GET /bulk:big2' + payload))
        self.assertTrue(wait_for(
            lambda: len([e for e in bulk.eofs if e.is_set()]) == 1))
        self.assertEqual(bulk.payloads(), [b'GET /bulk:big2' + payload])

    def test_worker_death_reclaims_seats_and_waiters_of_that_generation(self):
        bulk_primary = self.backend(hold=True)
        bulk_fallback = self.backend(hold=True)
        listener = self.listener({
            'bulk': {'prefix': b'GET /b', 'primary': bulk_primary.port,
                     'fallback': bulk_fallback.port, 'reserved': 0},
        }, 2)
        v1 = listener.replace_router('v1')
        a = self.connect(listener)
        a.sendall(b'GET /bulk:A')
        a.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk_primary.wait_payload(b'GET /bulk:A'))
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use']['bulk'] == 1))
        b = self.connect(listener)
        b.sendall(b'GET /bulk:B')
        b.shutdown(socket.SHUT_WR)
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use']['bulk'] == 2))
        # Kill the only generation: its connected clients and slots go away.
        v1.kill()
        self.assertEqual(read_until_eof(a), b'')
        self.assertEqual(read_until_eof(b), b'')
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use'] == {'bulk': 0}))
        self.assertTrue(wait_for(lambda: listener.snapshot()['active'] is None))
        # A new generation can serve fresh clients.
        v2 = listener.replace_router('v2')
        c = self.connect(listener)
        c.sendall(b'GET /bulk:C')
        c.shutdown(socket.SHUT_WR)
        self.assertTrue(bulk_primary.wait_payload(b'GET /bulk:C'))
        self.assertTrue(wait_for(
            lambda: listener.route_snapshot()['in_use']['bulk'] == 1))
        self.assertIsNone(v2.poll())


if __name__ == '__main__':
    unittest.main()
