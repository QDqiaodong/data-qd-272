"""Acceptance tests for mux_worker.py.

Real managed worker processes, real local clients and a loopback
aggregator that sends and records individual frames.  Timing is driven
by received frames, received EOFs and explicit synchronization only.
"""

import collections
import queue
import socket
import struct
import threading
import time
import unittest
from pathlib import Path

from activation import ManagedListener, TransitionError

MUX = Path(__file__).with_name('mux_worker.py')
WORKER = Path(__file__).with_name('worker.py')

T_OPEN = 1
T_OPEN_OK = 2
T_DATA = 3
T_WINDOW = 4
T_FIN = 5
T_RESET = 6
MAX_DATA = 1024
HEADER = struct.Struct('!BIH')
UINT32 = struct.Struct('!I')


def read_exactly(conn, size):
    data = bytearray()
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise AssertionError('EOF after %d of %d bytes' % (len(data), size))
        data += chunk
    return bytes(data)


def read_until_eof(conn):
    data = bytearray()
    while True:
        chunk = conn.recv(4096)
        if not chunk:
            return bytes(data)
        data += chunk


def read_line(conn):
    data = b''
    while not data.endswith(b'\n'):
        chunk = conn.recv(256)
        if not chunk:
            break
        data += chunk
    return data


class Aggregator:
    """Loopback mux aggregator endpoint, driven explicitly by the test.

    Records every frame the worker sends (stream ids, data, credits) and
    sends frames on demand, including deliberately split or partial ones.
    """

    def __init__(self, port=None):
        self.server = socket.socket()
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(('127.0.0.1', 0 if port is None else port))
        self.server.listen(4)
        self.port = self.server.getsockname()[1]
        self._events = queue.Queue()
        self._seen = []
        self._cond = threading.Condition()
        self._lock = threading.Lock()
        self.history = []                      # every event, in arrival order
        self.window_totals = collections.Counter()
        self._conn = None
        self._closed = False
        threading.Thread(target=self._accept_loop,
                         name='aggregator-accept', daemon=True).start()

    # ------------------------------------------------------------- receiving

    def _accept_loop(self):
        while not self._closed:
            try:
                conn, _ = self.server.accept()
            except OSError:
                return
            with self._lock:
                self._conn = conn
            self._emit(('accepted',))
            threading.Thread(target=self._read_loop, args=(conn,),
                             name='aggregator-read', daemon=True).start()

    def _read_loop(self, conn):
        buf = bytearray()
        try:
            while True:
                data = conn.recv(65536)
                if not data:
                    break
                buf += data
                while len(buf) >= 7:
                    ftype, sid, length = HEADER.unpack(buf[:7])
                    valid = (
                        ftype in (T_OPEN, T_DATA, T_WINDOW, T_FIN, T_RESET)
                        and sid >= 1
                        and ((ftype in (T_OPEN, T_FIN, T_RESET) and length == 0)
                             or (ftype == T_WINDOW and length == 4)
                             or (ftype == T_DATA and 1 <= length <= MAX_DATA)))
                    if not valid:
                        self._emit(('bad', ftype, sid, length))
                        break
                    if len(buf) < 7 + length:
                        break
                    payload = bytes(buf[7:7 + length])
                    del buf[:7 + length]
                    self._record(ftype, sid, payload)
        except OSError:
            pass
        self._emit(('closed',))
        try:
            conn.close()
        except OSError:
            pass

    def _record(self, ftype, sid, payload):
        if ftype == T_OPEN:
            event = ('open', sid)
        elif ftype == T_DATA:
            event = ('data', sid, payload)
        elif ftype == T_WINDOW:
            event = ('window', sid, UINT32.unpack(payload)[0])
        elif ftype == T_FIN:
            event = ('fin', sid)
        else:
            event = ('reset', sid)
        self._emit(event)

    def _emit(self, event):
        with self._cond:
            self.history.append(event)
            if event[0] == 'window':
                self.window_totals[event[1]] += event[2]
            self._cond.notify_all()
        self._events.put(event)

    # --------------------------------------------------------- expectations

    def expect(self, kind, sid=None, timeout=5.0):
        for event in self._seen:
            if self._matches(event, kind, sid):
                self._seen.remove(event)
                return event
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(
                    'timed out waiting for %r sid=%r (seen so far: %r)'
                    % (kind, sid, self._seen))
            try:
                event = self._events.get(timeout=remaining)
            except queue.Empty:
                continue
            if self._matches(event, kind, sid):
                return event
            self._seen.append(event)

    @staticmethod
    def _matches(event, kind, sid):
        if event[0] != kind:
            return False
        return sid is None or (len(event) > 1 and event[1] == sid)

    def expect_data(self, sid, payload, timeout=5.0):
        """Collect DATA frames for *sid* until they concatenate to *payload*."""
        got = bytearray()
        deadline = time.monotonic() + timeout
        while len(got) < len(payload):
            event = self.expect('data', sid,
                                max(0.1, deadline - time.monotonic()))
            got += event[2]
            if bytes(got) != payload[:len(got)]:
                raise AssertionError(
                    'stream %d data diverged: got %r, expected prefix of %r'
                    % (sid, bytes(got), payload))
        return bytes(got)

    def expect_window_total(self, sid, total, timeout=5.0):
        with self._cond:
            done = self._cond.wait_for(
                lambda: self.window_totals[sid] >= total, timeout)
            actual = self.window_totals[sid]
        if not done or actual != total:
            raise AssertionError('stream %d returned credit: got %d, '
                                 'expected exactly %d' % (sid, actual, total))

    def window_total(self, sid):
        with self._cond:
            return self.window_totals[sid]

    def any_event(self, kind, sid):
        with self._cond:
            return any(self._matches(event, kind, sid)
                       for event in self.history)

    def events_of(self, kind):
        with self._cond:
            return [event for event in self.history if event[0] == kind]

    def reset_stats(self):
        """Forget the dead link; the next uplink starts a fresh history."""
        with self._cond:
            self.history.clear()
            self.window_totals.clear()
        self._seen.clear()
        while True:
            try:
                self._events.get_nowait()
            except queue.Empty:
                break

    # ---------------------------------------------------------------- sending

    def send_frame(self, ftype, sid, payload=b''):
        frame = HEADER.pack(ftype, sid, len(payload)) + payload
        with self._lock:
            conn = self._conn
        if conn is None:
            raise AssertionError('no uplink connection to send on')
        conn.sendall(frame)

    def send_raw(self, data):
        with self._lock:
            conn = self._conn
        conn.sendall(data)

    def open_ok(self, sid, credit):
        self.send_frame(T_OPEN_OK, sid, UINT32.pack(credit))

    def window(self, sid, amount):
        self.send_frame(T_WINDOW, sid, UINT32.pack(amount))

    def data(self, sid, payload):
        for offset in range(0, len(payload), MAX_DATA):
            self.send_frame(T_DATA, sid, payload[offset:offset + MAX_DATA])

    def fin(self, sid):
        self.send_frame(T_FIN, sid)

    def reset(self, sid):
        self.send_frame(T_RESET, sid)

    def close_uplink(self):
        with self._lock:
            conn = self._conn
            self._conn = None
        if conn is not None:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def close(self):
        self._closed = True
        try:
            self.server.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.server.close()
        except OSError:
            pass
        self.close_uplink()


class MuxWorkerTest(unittest.TestCase):
    def setUp(self):
        self.hub = Aggregator()
        self.listener = ManagedListener(connection_limit=4)
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            try:
                client.close()
            except OSError:
                pass
        self.listener.close()
        self.hub.close()

    def start_worker(self):
        self.worker = self.listener.replace(MUX, 'mux', str(self.hub.port))
        return self.worker

    def connect(self, rcvbuf=None):
        client = socket.socket()
        if rcvbuf is not None:
            client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        client.settimeout(5)
        client.connect(self.listener.address)
        self.clients.append(client)
        return client

    # ------------------------------------------------------------------ tests

    def test_credit_half_close_and_reverse_backpressure(self):
        hub = self.hub
        self.start_worker()

        # A connects first; the worker dials the single uplink for it.
        a = self.connect()
        hub.expect('accepted')
        hub.expect('open', 1)
        a_payload_1 = b'A1' * 500  # 1000 bytes sent before any OPEN_OK
        a.sendall(a_payload_1)
        # A's OPEN_OK arrives split across two writes and grants zero credit.
        frame = HEADER.pack(T_OPEN_OK, 1, 4) + UINT32.pack(0)
        hub.send_raw(frame[:3])
        hub.send_raw(frame[3:])

        # B gets exactly enough credit for its request, then half-closes.
        b = self.connect()
        hub.expect('open', 2)
        b_request = b'B' * 1500
        hub.open_ok(2, len(b_request))
        b.sendall(b_request)
        b.shutdown(socket.SHUT_WR)
        hub.expect_data(2, b_request)
        # The last byte spent the credit exactly; FIN is still sent.
        hub.expect('fin', 2)
        self.assertEqual(hub.window_total(2), 4096)  # only the initial grant
        # A had zero credit: not a single DATA frame for it so far.
        self.assertFalse(hub.any_event('data', 1))

        # First complete reverse chunk for B.
        hub.data(2, b'b-reply-1')
        self.assertEqual(read_exactly(b, 9), b'b-reply-1')
        hub.expect_window_total(2, 4096 + 9)

        # A keeps writing while uncredited; once credit arrives, the waiting
        # and the later-written bytes flow in their original order.
        a_payload_2 = b'A2' * 100
        a.sendall(a_payload_2)
        hub.window(1, len(a_payload_1) + len(a_payload_2))
        hub.expect_data(1, a_payload_1 + a_payload_2)

        # Reverse data and FIN for A: A sees the bytes, then EOF.
        hub.data(1, b'a-answer')
        hub.fin(1)
        self.assertEqual(read_exactly(a, 8), b'a-answer')
        self.assertEqual(a.recv(1), b'')
        # Even the final bytes written locally are returned as credit.
        hub.expect_window_total(1, 4096 + 8)

        # A's write half is still open and keeps flowing when credited.
        a.sendall(b'A3')
        hub.window(1, 2)
        hub.expect_data(1, b'A3')

        # Reverse backpressure: C never reads; its per-stream buffer stays
        # within the credit/buffer limits and D still completes normally.
        c = self.connect(rcvbuf=1024)
        hub.expect('open', 3)
        hub.open_ok(3, 0)
        c_stall = b'C' * 4096
        hub.data(3, c_stall)  # exactly the granted reverse credit

        d = self.connect()
        hub.expect('open', 4)
        d_request = b'D' * 100
        hub.open_ok(4, len(d_request))
        d.sendall(d_request)
        d.shutdown(socket.SHUT_WR)
        hub.expect_data(4, d_request)
        hub.expect('fin', 4)
        hub.data(4, b'd-reply')
        hub.fin(4)
        self.assertEqual(read_exactly(d, 7), b'd-reply')
        self.assertEqual(d.recv(1), b'')

        # Credit is returned only for bytes actually written to C's socket,
        # never more than the 4096 granted plus the 4096 delivered.
        self.assertLessEqual(hub.window_total(3), 4096 + 4096)
        # C starts reading: everything drains and the accounting is exact.
        self.assertEqual(read_exactly(c, 4096), c_stall)
        hub.expect_window_total(3, 4096 + 4096)

    def test_stream_reset_isolated_and_link_failure_redials(self):
        hub = self.hub
        self.start_worker()

        a = self.connect()
        hub.expect('accepted')
        hub.expect('open', 1)
        b = self.connect()
        hub.expect('open', 2)
        hub.open_ok(1, 100)
        hub.open_ok(2, 100)
        a.sendall(b'A' * 50)
        hub.expect_data(1, b'A' * 50)  # A has 50 credit left now

        # B still has reverse data to receive when A's error strikes.
        hub.data(2, b'b-part')
        self.assertEqual(read_exactly(b, 6), b'b-part')

        # A WINDOW that overflows A's send credit resets only stream A.
        hub.window(1, 4096)  # 50 + 4096 > 4096
        hub.expect('reset', 1)
        self.assertEqual(read_until_eof(a), b'')

        # The same uplink still delivers B's remaining data and FIN.
        hub.data(2, b'b-rest')
        hub.fin(2)
        self.assertEqual(read_exactly(b, 6), b'b-rest')
        self.assertEqual(b.recv(1), b'')  # EOF only after the data

        # Late well-formed frames for the reset stream are discarded.
        hub.data(1, b'late-data')
        hub.window(1, 10)
        hub.fin(1)
        # B's other direction keeps working on the same uplink.
        b.sendall(b'B2')
        hub.expect_data(2, b'B2')

        # C is fully alive; the uplink dies in the middle of a reverse frame.
        c = self.connect()
        hub.expect('open', 3)
        hub.open_ok(3, 100)
        c.sendall(b'C1')
        hub.expect_data(3, b'C1')
        hub.send_raw(HEADER.pack(T_DATA, 3, 5)[:4])  # half a frame header
        hub.close_uplink()
        hub.expect('closed')

        # Every old stream sees the link failure; the worker keeps running.
        self.assertEqual(read_until_eof(c), b'')
        self.assertIsNone(self.worker.poll())

        # A fresh client re-dials: a new uplink with its own stream-id space,
        # and nothing from the dead streams is replayed on it.
        hub.reset_stats()
        e = self.connect()
        hub.expect('accepted')
        hub.expect('open', 1)
        hub.open_ok(1, 100)
        e.sendall(b'E-data')
        hub.expect_data(1, b'E-data')
        self.assertEqual(hub.events_of('open'), [('open', 1)])
        self.assertEqual(hub.events_of('data'), [('data', 1, b'E-data')])
        self.assertEqual(hub.events_of('reset'), [])
        self.assertEqual(hub.events_of('fin'), [])

    def test_failed_dial_closes_waiting_clients_and_allows_retry(self):
        # A port with nobody listening: the dial is refused.
        probe = socket.socket()
        probe.bind(('127.0.0.1', 0))
        dead_port = probe.getsockname()[1]
        probe.close()

        listener = ManagedListener(connection_limit=2)
        try:
            worker = listener.replace(MUX, 'mux', str(dead_port))
            first = socket.create_connection(listener.address, timeout=5)
            self.assertEqual(read_until_eof(first), b'')  # closed by the dial
            first.close()
            self.assertIsNone(worker.poll())  # worker survives, clients retry

            hub = Aggregator(port=dead_port)
            try:
                second = socket.create_connection(listener.address, timeout=5)
                hub.expect('accepted')
                hub.expect('open', 1)
                hub.open_ok(1, 10)
                second.sendall(b'ping')
                hub.expect_data(1, b'ping')
                hub.data(1, b'pong')
                self.assertEqual(read_exactly(second, 4), b'pong')
                second.close()
            finally:
                hub.close()
        finally:
            listener.close()

    def test_mux_worker_drains_for_the_next_generation(self):
        self.start_worker()
        second = self.listener.replace(WORKER, 'wm')
        self.assertEqual(self.worker.wait(timeout=5), 0)  # mux drained out
        client = self.connect()
        client.sendall(b'hello\n')
        self.assertEqual(read_line(client), b'wm:hello\n')
        self.assertIsNone(second.poll())

    def test_invalid_port_fails_startup(self):
        for bad in ('0', '65536', 'not-a-port'):
            with self.assertRaises(TransitionError) as caught:
                self.listener.replace(MUX, 'mux', bad)
            self.assertEqual(caught.exception.reason, 'startup-failed')
        # The failed candidates left no generation behind.
        self.assertEqual(self.listener.snapshot(), {
            'active': None, 'starting': None, 'draining': None, 'in_use': 0})


if __name__ == '__main__':
    unittest.main()
