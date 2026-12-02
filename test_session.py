"""Acceptance and regression tests for SessionListener / run_session_worker.

Every scenario uses real TCP clients, real session-worker subprocesses and an
independent loopback Hub that records each ``handle`` entry (process label,
per-generation sequence and raw request bytes) and releases gated handlers.
All synchronization is driven by recorded events, snapshots, process exits
and real data; generous timeouts only prevent hangs.

The three local-acceptance scenarios from the task description are encoded
as ``SessionHandoverAcceptanceTest`` (failed candidate + continuous v2
handover) and ``SessionTimeoutAcceptanceTest`` (a started handler outlives the
replacement deadline).
"""

import os
import queue
import signal
import socket
import threading
import time
import unittest
from pathlib import Path

from activation import SessionListener, TransitionError

HERE = Path(__file__).with_name
FIXTURE = HERE('session_fixture.py')
WORKER = HERE('worker.py')

READ_TIMEOUT = 20.0


def wait_for(predicate, timeout=15.0):
    deadline = time.monotonic() + timeout
    while True:
        if predicate():
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.01)


def process_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class Reader:
    """Buffered socket reader so coalesced lines/raw bodies stay ordered."""

    def __init__(self, conn, timeout=READ_TIMEOUT):
        self.conn = conn
        self.buf = b''
        conn.settimeout(timeout)

    def line(self, timeout=READ_TIMEOUT):
        self.conn.settimeout(timeout)
        while b'\n' not in self.buf:
            chunk = self.conn.recv(4096)
            if not chunk:
                if self.buf:
                    line, self.buf = self.buf, b''
                    return line
                return b''
            self.buf += chunk
        line, self.buf = self.buf.split(b'\n', 1)
        return line + b'\n'

    def exact(self, size, timeout=READ_TIMEOUT):
        self.conn.settimeout(timeout)
        while len(self.buf) < size:
            chunk = self.conn.recv(min(65536, size - len(self.buf)))
            if not chunk:
                raise AssertionError('EOF after %d of %d bytes'
                                     % (len(self.buf), size))
            self.buf += chunk
        data = self.buf[:size]
        self.buf = self.buf[size:]
        return data

    def to_eof(self, timeout=READ_TIMEOUT):
        self.conn.settimeout(timeout)
        data = bytearray(self.buf)
        self.buf = b''
        while True:
            chunk = self.conn.recv(65536)
            if not chunk:
                return bytes(data)
            data += chunk


def listen_backlog_depth(port):
    """Completed-but-unaccepted connections on the LISTEN socket *port*."""
    for path in ('/proc/net/tcp', '/proc/net/tcp6'):
        try:
            with open(path) as handle:
                rows = handle.read().splitlines()[1:]
        except OSError:
            continue
        for row in rows:
            parts = row.split()
            if parts[3] != '0A':  # LISTEN
                continue
            if int(parts[1].rsplit(':', 1)[1], 16) == port:
                return int(parts[4].split(':')[1], 16)  # rx_queue
    return 0


class SessionHub:
    """Test-side loopback control server for the session fixture processes."""

    def __init__(self):
        self._server = socket.socket()
        self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind(('127.0.0.1', 0))
        self._server.listen(16)
        self.port = self._server.getsockname()[1]
        self._events = queue.Queue()
        self._seen = []
        self._links = {}
        self._links_lock = threading.Lock()
        self._cond = threading.Condition()
        self.calls = []  # (label, seq, raw request bytes)
        self._closed = False
        threading.Thread(target=self._accept_loop, name='session-hub-accept',
                         daemon=True).start()

    def _accept_loop(self):
        while not self._closed:
            try:
                conn, _ = self._server.accept()
            except OSError:
                return
            threading.Thread(target=self._read_loop, args=(conn,),
                             name='session-hub-read', daemon=True).start()

    def _read_loop(self, conn):
        label = None
        buffered = b''
        try:
            while True:
                data = conn.recv(4096)
                if not data:
                    break
                buffered += data
                while b'\n' in buffered:
                    line, buffered = buffered.split(b'\n', 1)
                    text = line.decode('ascii', 'replace')
                    if text.startswith('init '):
                        label = text.split(' ', 1)[1]
                        with self._links_lock:
                            self._links[label] = conn
                    if text.startswith('enter '):
                        parts = text.split(' ', 3)
                        try:
                            call_label = parts[1]
                            seq = int(parts[2])
                            request = bytes.fromhex(parts[3])
                        except (IndexError, ValueError):
                            pass
                        else:
                            with self._cond:
                                self.calls.append((call_label, seq, request))
                                self._cond.notify_all()
                    self._events.put(text)
        except OSError:
            pass
        if label is not None:
            self._events.put('closed ' + label)
        try:
            conn.close()
        except OSError:
            pass

    def reply(self, label, text):
        with self._links_lock:
            conn = self._links.get(label)
        if conn is None:
            raise AssertionError('no hub link registered for label %r' % label)
        conn.sendall(text.encode('ascii') + b'\n')

    def expect(self, text, timeout=15.0):
        if text in self._seen:
            self._seen.remove(text)
            return
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError('timed out waiting for hub event %r; '
                                     'seen=%r' % (text, self._seen))
            try:
                event = self._events.get(timeout=remaining)
            except queue.Empty:
                continue
            if event == text:
                return
            self._seen.append(event)

    def wait_call(self, label, request, timeout=15.0):
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                for record in self.calls:
                    if record[0] == label and record[2] == request:
                        return record
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError(
                        'no handle call %r %r; calls=%r'
                        % (label, request, self.calls))
                self._cond.wait(remaining)

    def calls_for(self, label):
        with self._cond:
            return [record for record in self.calls if record[0] == label]

    def all_calls(self):
        with self._cond:
            return list(self.calls)

    def close(self):
        self._closed = True
        try:
            self._server.close()
        except OSError:
            pass
        with self._links_lock:
            links = list(self._links.values())
        for conn in links:
            try:
                conn.close()
            except OSError:
                pass


class SessionTestCase(unittest.TestCase):
    def setUp(self):
        self.hub = SessionHub()
        self.clients = []
        self._readers = {}

    def tearDown(self):
        for client in self.clients:
            try:
                client.close()
            except OSError:
                pass
        if hasattr(self, 'listener'):
            self.listener.close()
        self.hub.close()

    def reader(self, client):
        reader = self._readers.get(id(client))
        if reader is None:
            reader = Reader(client)
            self._readers[id(client)] = reader
        return reader

    def connect(self, rcvbuf=None):
        if rcvbuf is None:
            client = socket.create_connection(self.listener.address, timeout=10)
        else:
            client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
            client.settimeout(10)
            client.connect(self.listener.address)
        self.clients.append(client)
        return client

    def line(self, client, timeout=READ_TIMEOUT):
        return self.reader(client).line(timeout)

    def replace_async(self, label, *args, timeout=3):
        args = tuple(str(arg) for arg in args)
        box = {}

        def call():
            try:
                box['popen'] = self.listener.replace(
                    FIXTURE, label, *args, timeout=timeout)
            except Exception as exc:  # asserted by the test body
                box['error'] = exc

        thread = threading.Thread(target=call, name='replace-caller',
                                  daemon=True)
        thread.start()
        return box, thread

    def wait_snapshot(self, predicate, timeout=15.0):
        deadline = time.monotonic() + timeout
        last = None
        while True:
            last = self.listener.snapshot()
            if predicate(last):
                return last
            if time.monotonic() >= deadline:
                raise AssertionError('snapshot condition not reached; last=%r'
                                     % (last,))
            time.sleep(0.02)

    def find_session(self, predicate, timeout=10.0):
        deadline = time.monotonic() + timeout
        while True:
            for session in list(self.listener._sessions.values()):
                if predicate(session):
                    return session
            if time.monotonic() >= deadline:
                raise AssertionError('no session matched predicate')
            time.sleep(0.01)

    def assert_connection_open(self, conn):
        conn.setblocking(False)
        try:
            try:
                data = conn.recv(1, socket.MSG_PEEK)
            except BlockingIOError:
                return
            self.fail('connection is not open (peek returned %r)' % (data,))
        finally:
            conn.setblocking(True)
            conn.settimeout(READ_TIMEOUT)

    def assertProcessGone(self, pid):
        self.assertTrue(wait_for(lambda: not process_alive(pid)),
                        'process %d still exists' % pid)


class SessionHandoverAcceptanceTest(SessionTestCase):
    """Acceptance scenarios 1 and 2 in one continuous script."""

    def setUp(self):
        super().setUp()
        self.listener = SessionListener(backlog=8, connection_limit=2,
                                        send_buffer=1024)
        self.address = self.listener.address

    def test_failed_candidate_then_continuous_v2_handover(self):
        hub = self.hub

        # Start generation v1; the first ready generation takes traffic.
        box, thread = self.replace_async('v1', hub.port)
        hub.expect('init v1')
        hub.reply('v1', 'ok')
        thread.join(timeout=10)
        self.assertFalse(thread.is_alive())
        self.assertNotIn('error', box, box.get('error'))
        v1 = box['popen']
        self.assertEqual(self.listener.snapshot()['active'], v1.pid)

        # A sends a request whose handler blocks and eventually returns a
        # full 128 KiB response.  A tiny client receive buffer keeps most of
        # that response out of the kernel while A stops reading.
        a = self.connect(rcvbuf=1024)
        a.sendall(b'HOLD-BIG\n')
        hub.expect('held v1 1')
        hub.wait_call('v1', b'HOLD-BIG\n')
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['in_use'] == 1))

        # B is served once by v1, then leaves half of the next line.
        b = self.connect()
        b.sendall(b'B-ONE\n')
        self.assertEqual(self.line(b), b'v1:B-ONE\n')
        hub.wait_call('v1', b'B-ONE\n')
        b.sendall(b'B2-first')
        self.find_session(lambda s: b'B2-first' in bytes(s.line))

        # C fills no slot (A and B hold both); its connection waits in the
        # kernel listen queue at the unchanged address.
        c = self.connect()
        c.sendall(b'C-ONE\n')
        self.assertTrue(wait_for(
            lambda: listen_backlog_depth(self.address[1]) == 1))
        self.assertEqual(self.listener.snapshot()['in_use'], 2)
        self.assertNotIn(b'C-ONE\n', [r[2] for r in hub.all_calls()])

        # Candidate vbad initializes successfully and the listener enters
        # quiescing (old gen yields new work, candidate waits for the gate).
        bad_box, bad_thread = self.replace_async('vbad', hub.port, timeout=10)
        hub.expect('init vbad')
        hub.reply('vbad', 'ok')
        snap = self.wait_snapshot(
            lambda s: s['phase'] == 'quiescing'
            and s['starting'] is not None
            and s['draining'] == v1.pid)
        bad_pid = snap['starting']
        self.assertNotEqual(bad_pid, v1.pid)

        # Another replacement while the transition is open is busy and starts
        # no process.
        with self.assertRaises(TransitionError) as caught:
            self.listener.replace(FIXTURE, 'extra', str(hub.port))
        self.assertEqual(caught.exception.reason, 'busy')
        self.assertEqual(hub.calls_for('vbad'), [])  # no business yet

        # The candidate is terminated for real while A is still blocked.
        os.kill(bad_pid, signal.SIGKILL)
        bad_thread.join(timeout=10)
        self.assertFalse(bad_thread.is_alive())
        self.assertIn('error', bad_box)
        self.assertEqual(bad_box['error'].reason, 'startup-failed')
        hub.expect('closed vbad')
        self.assertProcessGone(bad_pid)

        # The old generation regained eligibility with all state intact.
        snap = self.listener.snapshot()
        self.assertEqual(snap['phase'], 'idle')
        self.assertEqual(snap['active'], v1.pid)
        self.assertIsNone(snap['starting'])
        self.assertIsNone(snap['draining'])
        self.assertEqual(snap['in_use'], 2)
        self.assertEqual(
            sum(1 for r in hub.calls_for('v1') if r[2] == b'HOLD-BIG\n'), 1)
        self.assertTrue(
            wait_for(lambda: listen_backlog_depth(self.address[1]) == 1))
        self.assert_connection_open(a)
        self.assert_connection_open(c)

        # B completes the held partial request; v1 delivers it fully.
        b.sendall(b'-rest\n')
        self.assertEqual(self.line(b), b'v1:B2-first-rest\n')
        hub.wait_call('v1', b'B2-first-rest\n')

        # Scenario 2: B sends part of another request, then v2 is started.
        b.sendall(b'B3-part')
        self.find_session(lambda s: b'B3-part' in bytes(s.line))
        v2_box, v2_thread = self.replace_async('v2', hub.port, timeout=10)
        hub.expect('init v2')
        hub.reply('v2', 'ok')
        snap = self.wait_snapshot(
            lambda s: s['phase'] == 'quiescing'
            and s['starting'] is not None
            and s['draining'] == v1.pid)
        v2_pid = snap['starting']

        # After quiescing is observable B completes the partial and pipelines
        # another complete request; both must wait for the cutover.
        b.sendall(b'-B3-tail\nB4-FULL\n')
        self.find_session(lambda s: len(s.queue) == 2
                          and any(b'B3' in frame for frame in s.queue))

        # Release A's blocked handler: v1 produces the 128 KiB response and
        # all old-gen started processing is now concluded.
        hub.reply('v1', 'release 1')
        v2_thread.join(timeout=15)
        self.assertFalse(v2_thread.is_alive())
        self.assertNotIn('error', v2_box, msg=repr(v2_box.get('error')))
        v2 = v2_box['popen']
        self.assertEqual(v2.pid, v2_pid)

        # The big response has been produced but still has bytes in the
        # listener's user-space output queue because A is not reading.
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['pending_output'] > 0),
            'pending_output stayed zero: %r' % self.listener.snapshot())

        # The old generation exits and is reaped despite the undelivered
        # response bytes; those bytes stay queued on A's original connection.
        self.assertEqual(v1.wait(timeout=10), 0)
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['draining'] is None))

        # B gets the two v2 responses in request order on the same socket.
        self.assertEqual(self.line(b), b'v2:B3-part-B3-tail\n')
        self.assertEqual(self.line(b), b'v2:B4-FULL\n')
        hub.wait_call('v2', b'B3-part-B3-tail\n')
        hub.wait_call('v2', b'B4-FULL\n')

        # A sends its next request while the old big response is still
        # unread; v2 processes it (transport continuity, new app state).
        a.sendall(b'A-NEXT\n')
        hub.wait_call('v2', b'A-NEXT\n', timeout=15)

        # On the original connection A reads the complete old response first
        # and only then the v2 response.
        ra = self.reader(a)
        self.assertEqual(ra.exact(131072), b'Z' * 131072)
        self.assertEqual(ra.line(), b'v2:A-NEXT\n')

        # Write-direction half-close: after the complete responses the server
        # closes and A sees EOF; the freed slot admits the waiting C.
        a.shutdown(socket.SHUT_WR)
        self.assertEqual(ra.to_eof(), b'')
        self.assertTrue(wait_for(
            lambda: listen_backlog_depth(self.address[1]) == 0))
        self.assertEqual(self.line(c), b'v2:C-ONE\n')
        hub.wait_call('v2', b'C-ONE\n')
        # A's slot was handed to C: B and C are the two occupied sessions.
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['in_use'] == 2))
        # Closing C releases its slot again.
        c.close()
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['in_use'] == 1))

        # Every complete request was handled exactly once; vbad did no work.
        calls = hub.all_calls()

        def count(label, request):
            return sum(1 for record in calls
                       if record[0] == label and record[2] == request)

        self.assertEqual(count('v1', b'HOLD-BIG\n'), 1)
        self.assertEqual(count('v1', b'B-ONE\n'), 1)
        self.assertEqual(count('v1', b'B2-first-rest\n'), 1)
        self.assertEqual(hub.calls_for('vbad'), [])
        self.assertEqual(count('v2', b'B3-part-B3-tail\n'), 1)
        self.assertEqual(count('v2', b'B4-FULL\n'), 1)
        self.assertEqual(count('v2', b'A-NEXT\n'), 1)
        self.assertEqual(count('v2', b'C-ONE\n'), 1)

        # Closing the listener reclaims the remaining real process and the
        # listening address.
        self.listener.close()
        self.assertProcessGone(v2.pid)
        with self.assertRaises(OSError):
            socket.create_connection(self.address, timeout=2)


class SessionTimeoutAcceptanceTest(SessionTestCase):
    """Acceptance scenario 3: a started handler outlives the timeout."""

    def setUp(self):
        super().setUp()
        self.listener = SessionListener(connection_limit=2)

    def test_started_handler_beyond_timeout_keeps_old_gen(self):
        hub = self.hub
        box, thread = self.replace_async('v1', hub.port)
        hub.expect('init v1')
        hub.reply('v1', 'ok')
        thread.join(timeout=10)
        self.assertNotIn('error', box, box.get('error'))
        v1 = box['popen']

        d = self.connect()
        d.sendall(b'HOLD-D\n')
        hub.expect('held v1 1')
        hub.wait_call('v1', b'HOLD-D\n')
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['in_use'] == 1))

        # The candidate initializes quickly, but the quiescing gate waits on
        # D's still-running handler and the single shared deadline expires.
        slow_box, slow_thread = self.replace_async('vslow', hub.port,
                                                   timeout=2.0)
        hub.expect('init vslow')
        hub.reply('vslow', 'ok')
        snap = self.wait_snapshot(
            lambda s: s['phase'] == 'quiescing'
            and s['starting'] is not None)
        slow_pid = snap['starting']

        slow_thread.join(timeout=10)
        self.assertFalse(slow_thread.is_alive())
        self.assertIn('error', slow_box)
        self.assertEqual(slow_box['error'].reason, 'startup-timeout')
        hub.expect('closed vslow')
        self.assertProcessGone(slow_pid)

        # The old generation still owns the session and keeps its eligibility;
        # the blocked request was not redone.
        snap = self.listener.snapshot()
        self.assertEqual(snap['phase'], 'idle')
        self.assertEqual(snap['active'], v1.pid)
        self.assertIsNone(snap['starting'])
        self.assertIsNone(snap['draining'])
        self.assertEqual(snap['in_use'], 1)
        self.assertIsNone(v1.poll())
        self.assert_connection_open(d)
        self.assertEqual(len(hub.calls_for('vslow')), 0)

        # Releasing the handler completes the original response on v1 and the
        # connection can immediately submit more requests.
        hub.reply('v1', 'release 1')
        self.assertEqual(self.line(d), b'held-response v1 1\n')
        hub.wait_call('v1', b'HOLD-D\n')
        d.sendall(b'D-AFTER\n')
        self.assertEqual(self.line(d), b'v1:D-AFTER\n')
        hub.wait_call('v1', b'D-AFTER\n')

        # The freed transition slot accepts a fresh generation and D continues
        # on the same connection under v2.
        v2_box, v2_thread = self.replace_async('v2', hub.port)
        hub.expect('init v2')
        hub.reply('v2', 'ok')
        v2_thread.join(timeout=10)
        self.assertNotIn('error', v2_box, v2_box.get('error'))
        v2 = v2_box['popen']
        d.sendall(b'D-NEXT\n')
        self.assertEqual(self.line(d), b'v2:D-NEXT\n')
        hub.wait_call('v2', b'D-NEXT\n')
        d.close()

        # Resource return after close, observed with real processes/slots.
        self.listener.close()
        self.assertProcessGone(v1.pid)
        self.assertProcessGone(v2.pid)
        self.assertEqual(self.listener.snapshot()['in_use'], 0)
        with self.assertRaises(OSError):
            socket.create_connection(self.listener.address, timeout=2)


class SessionProtocolTest(unittest.TestCase):
    """Wire framing, pipelining, half-close and validation with worker.py."""

    def setUp(self):
        self.listener = SessionListener(connection_limit=4)
        self.worker = self.listener.replace(WORKER, 'echo')
        self.clients = []
        self._readers = {}

    def tearDown(self):
        for client in self.clients:
            try:
                client.close()
            except OSError:
                pass
        self.listener.close()

    def connect(self):
        client = socket.create_connection(self.listener.address, timeout=10)
        self.clients.append(client)
        return client

    def line(self, client, timeout=READ_TIMEOUT):
        reader = self._readers.get(id(client))
        if reader is None:
            reader = Reader(client)
            self._readers[id(client)] = reader
        return reader.line(timeout)

    def test_initial_snapshot_shape(self):
        self.assertEqual(self.listener.snapshot(), {
            'active': self.worker.pid, 'starting': None, 'draining': None,
            'in_use': 0, 'phase': 'idle', 'pending_output': 0})

    def test_many_pipelined_requests_keep_order_and_unlimited_count(self):
        client = self.connect()
        count = 64
        payload = b''.join(b'req-%03d\n' % i for i in range(count))
        client.sendall(payload)
        for i in range(count):
            self.assertEqual(self.line(client), b'echo:req-%03d\n' % i)
        client.close()

    def test_oversized_request_delivers_prior_response_then_framing_error(self):
        client = self.connect()
        # First a valid request, then a 257-byte line (256 X + LF).
        client.sendall(b'ok-one\n' + b'X' * 256 + b'\n')
        self.assertEqual(self.line(client), b'echo:ok-one\n')
        self.assertEqual(self.line(client), b'ERR framing\n')
        self.assertEqual(self.line(client), b'')  # server closed

    def test_request_of_exactly_256_bytes_is_valid(self):
        client = self.connect()
        request = b'Y' * 255 + b'\n'  # exactly 256 bytes including LF
        self.assertEqual(len(request), 256)
        client.sendall(request)
        response = self.line(client)
        self.assertTrue(response.startswith(b'echo:'))
        self.assertEqual(response[len(b'echo:'):], request)

    def test_truncated_line_at_half_close_is_framing_error(self):
        client = self.connect()
        client.sendall(b'partial-line-without-lf')
        client.shutdown(socket.SHUT_WR)
        self.assertEqual(self.line(client), b'ERR framing\n')
        self.assertEqual(self.line(client), b'')

    def test_clean_half_close_finishes_response_then_eof(self):
        client = self.connect()
        client.sendall(b'hi\n')
        client.shutdown(socket.SHUT_WR)
        self.assertEqual(self.line(client), b'echo:hi\n')
        self.assertEqual(self.line(client), b'')

    def test_send_buffer_validation_and_socket_option(self):
        for bad in (True, False, 1023, 65537, 0, -1, '4096', 4096.0):
            with self.assertRaises((TypeError, ValueError)):
                SessionListener(send_buffer=bad)
        for ok in (None, 1024, 4096, 65536):
            listener = SessionListener(backlog=1, connection_limit=1,
                                      send_buffer=ok)
            listener.close()

        listener = SessionListener(connection_limit=1, send_buffer=65536)
        try:
            listener.replace(WORKER, 'buf')
            client = socket.create_connection(listener.address, timeout=5)
            deadline = time.monotonic() + 5
            session = None
            while time.monotonic() < deadline:
                sessions = list(listener._sessions.values())
                if sessions:
                    session = sessions[0]
                    break
                time.sleep(0.01)
            self.assertIsNotNone(session)
            actual = session.conn.getsockopt(
                socket.SOL_SOCKET, socket.SO_SNDBUF)
            # The requested value is set; Linux is allowed to double/clamp.
            self.assertGreaterEqual(actual, 65536)
            client.close()
        finally:
            listener.close()

    def test_constructor_and_replace_argument_validation(self):
        for bad in (True, False, 2.0, '2', None):
            with self.assertRaises(TypeError):
                SessionListener(connection_limit=bad)
            with self.assertRaises(TypeError):
                SessionListener(backlog=bad)
        for bad in (0, 9, -3):
            with self.assertRaises(ValueError):
                SessionListener(connection_limit=bad)
        for bad in (0, 33, -1):
            with self.assertRaises(ValueError):
                SessionListener(backlog=bad)
        with SessionListener(backlog=1, connection_limit=1):
            pass
        with SessionListener(backlog=32, connection_limit=8):
            pass

        listener = SessionListener()
        try:
            with self.assertRaises(TypeError):
                listener.replace(FIXTURE, 7)
            with self.assertRaises(ValueError):
                listener.replace(FIXTURE, '')
            with self.assertRaises(ValueError):
                listener.replace(FIXTURE, 'x' * 33)
            with self.assertRaises(ValueError):
                listener.replace(FIXTURE, 'ünïcode')
            with self.assertRaises(TypeError):
                listener.replace(FIXTURE, 'ok', 5)
            with self.assertRaises(ValueError):
                listener.replace(FIXTURE, 'ok', 'y' * 257)
            with self.assertRaises(ValueError):
                listener.replace(FIXTURE, 'ok', *('a',) * 9)
            with self.assertRaises(TypeError):
                listener.replace(FIXTURE, 'ok', timeout=True)
            with self.assertRaises(ValueError):
                listener.replace(FIXTURE, 'ok', timeout=0)
            with self.assertRaises(ValueError):
                listener.replace(FIXTURE, 'ok', timeout=10.5)
            self.assertEqual(listener.snapshot()['phase'], 'idle')
        finally:
            listener.close()

    def test_close_is_idempotent_and_blocks_replace(self):
        listener = SessionListener()
        listener.close()
        listener.close()
        with self.assertRaises(RuntimeError):
            listener.replace(FIXTURE, 'late')


class SessionHandlerErrorAndStagingTest(SessionTestCase):
    def setUp(self):
        super().setUp()
        self.listener = SessionListener(connection_limit=4)
        box, thread = self.replace_async('v1', self.hub.port)
        self.hub.expect('init v1')
        self.hub.reply('v1', 'ok')
        thread.join(timeout=10)
        self.assertNotIn('error', box, box.get('error'))
        self.v1 = box['popen']

    def test_handler_failure_closes_only_its_session(self):
        bad = self.connect()
        bad.sendall(b'BAD-RETURN\n')
        self.assertEqual(self.line(bad), b'ERR handler\n')
        self.assertEqual(self.line(bad), b'')
        self.hub.wait_call('v1', b'BAD-RETURN\n')

        raised = self.connect()
        raised.sendall(b'RAISE\n')
        self.assertEqual(self.line(raised), b'ERR handler\n')
        self.assertEqual(self.line(raised), b'')
        self.hub.wait_call('v1', b'RAISE\n')

        # Other sessions keep working on the same generation.
        good = self.connect()
        good.sendall(b'still-alive\n')
        self.assertEqual(self.line(good), b'v1:still-alive\n')
        self.hub.wait_call('v1', b'still-alive\n')

    def test_later_input_is_staged_at_most_256_bytes_and_others_flow(self):
        blocked = self.connect()
        blocked.sendall(b'HOLD-X\n')
        self.hub.expect('held v1 1')
        self.hub.wait_call('v1', b'HOLD-X\n')
        holder = self.find_session(
            lambda s: s.inflight is not None and b'HOLD-X' in s.inflight.frame)

        # Four valid 200-byte request lines (800 bytes) are pipelined behind
        # the blocked request; the listener may retain at most 256 bytes.
        long_frame = b'L' * 199 + b'\n'
        blocked.sendall(long_frame * 4)
        self.assertTrue(wait_for(lambda: holder.staged_bytes() >= 200))
        self.assertLessEqual(holder.staged_bytes(), 256)

        # A different session is served immediately: no head-of-line blocking.
        other = self.connect()
        other.sendall(b'y\n')
        self.assertEqual(self.line(other), b'v1:y\n')
        self.hub.wait_call('v1', b'y\n')

        # Release the holder; its response and all four long responses arrive
        # in request order on the original connection.
        self.hub.reply('v1', 'release 1')
        self.assertEqual(self.line(blocked), b'held-response v1 1\n')
        for _ in range(4):
            self.assertEqual(self.line(blocked), b'v1:' + long_frame)
        for i in range(4):
            self.hub.wait_call('v1', long_frame)
        blocked.close()


class SessionTransitionFailureTest(SessionTestCase):
    def setUp(self):
        super().setUp()
        self.listener = SessionListener(connection_limit=2)

    def start_v1(self):
        box, thread = self.replace_async('v1', self.hub.port)
        self.hub.expect('init v1')
        self.hub.reply('v1', 'ok')
        thread.join(timeout=10)
        self.assertNotIn('error', box, box.get('error'))
        return box['popen']

    def test_candidate_init_failure_keeps_old_generation(self):
        v1 = self.start_v1()
        box, thread = self.replace_async('vbad', self.hub.port)
        self.hub.expect('init vbad')
        self.hub.reply('vbad', 'fail boom')
        thread.join(timeout=10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(box['error'].reason, 'startup-failed')
        self.hub.expect('closed vbad')
        snap = self.listener.snapshot()
        self.assertEqual(snap['phase'], 'idle')
        self.assertEqual(snap['active'], v1.pid)
        self.assertIsNone(snap['starting'])

        client = self.connect()
        client.sendall(b'after-failure\n')
        self.assertEqual(self.line(client), b'v1:after-failure\n')
        self.hub.wait_call('v1', b'after-failure\n')

    def test_init_timeout_reclaims_candidate_and_busy_is_reported(self):
        box, thread = self.replace_async('slow', self.hub.port, timeout=2.0)
        self.hub.expect('init slow')
        self.wait_snapshot(lambda s: s['phase'] == 'starting'
                           and s['starting'] is not None)
        slow_pid = self.listener.snapshot()['starting']

        # A second replacement while initialization is pending is busy.
        with self.assertRaises(TransitionError) as caught:
            self.listener.replace(FIXTURE, 'extra', str(self.hub.port))
        self.assertEqual(caught.exception.reason, 'busy')

        thread.join(timeout=10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(box['error'].reason, 'startup-timeout')
        self.hub.expect('closed slow')
        self.assertProcessGone(slow_pid)
        self.assertIsNone(self.listener.snapshot()['starting'])

        # The freed slot starts a fresh generation immediately.
        v1 = self.start_v1()
        client = self.connect()
        client.sendall(b'fresh\n')
        self.assertEqual(self.line(client), b'v1:fresh\n')
        self.hub.wait_call('v1', b'fresh\n')
        self.listener.close()
        self.assertProcessGone(v1.pid)

    def test_active_generation_death_drops_inflight_session_without_redo(self):
        v1 = self.start_v1()
        client = self.connect()
        reader = self.reader(client)
        client.sendall(b'HOLD-D\n')
        self.hub.expect('held v1 1')
        self.hub.wait_call('v1', b'HOLD-D\n')

        os.kill(v1.pid, signal.SIGKILL)
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['active'] is None))
        # The affected session is disconnected and its slot is reclaimed.
        self.assertEqual(reader.line(timeout=10), b'')
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['in_use'] == 0))
        self.assertProcessGone(v1.pid)
        # The handler entered exactly once (no replay) and v1 is gone.
        self.assertEqual(
            sum(1 for r in self.hub.calls_for('v1') if r[2] == b'HOLD-D\n'),
            1)

        # A fresh generation serves new connections at the same address.
        box, thread = self.replace_async('v2', self.hub.port)
        self.hub.expect('init v2')
        self.hub.reply('v2', 'ok')
        thread.join(timeout=10)
        self.assertNotIn('error', box, box.get('error'))
        successor = box['popen']
        new_client = self.connect()
        new_client.sendall(b'after-crash\n')
        self.assertEqual(self.line(new_client), b'v2:after-crash\n')
        self.hub.wait_call('v2', b'after-crash\n')
        self.listener.close()
        self.assertProcessGone(successor.pid)


if __name__ == '__main__':
    unittest.main(verbosity=2)
