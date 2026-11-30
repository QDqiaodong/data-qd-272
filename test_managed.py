import os
import queue
import socket
import threading
import time
import unittest
from pathlib import Path

from activation import ManagedListener, TransitionError


FIXTURE = Path(__file__).with_name('managed_fixture.py')
WORKER = Path(__file__).with_name('worker.py')


def wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while True:
        if predicate():
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.01)


def listen_backlog_depth(port):
    """Connections completed by the kernel but not yet accepted on *port*."""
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


def process_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def read_line(conn):
    data = b''
    while not data.endswith(b'\n'):
        chunk = conn.recv(256)
        if not chunk:
            break
        data += chunk
    return data


class ControlHub:
    """Test-side server the fixture workers report to and take orders from."""

    def __init__(self):
        self._server = socket.socket()
        self._server.bind(('127.0.0.1', 0))
        self._server.listen(8)
        self.port = self._server.getsockname()[1]
        self._events = queue.Queue()
        self._seen = []
        self._links = {}
        self._lock = threading.Lock()
        self._closed = False
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def _accept_loop(self):
        while not self._closed:
            try:
                conn, _ = self._server.accept()
            except OSError:
                return
            threading.Thread(target=self._read_loop, args=(conn,), daemon=True).start()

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
                        with self._lock:
                            self._links[label] = conn
                    self._events.put(text)
        except OSError:
            pass
        if label is not None:
            self._events.put('closed ' + label)
        conn.close()

    def reply(self, label, text):
        with self._lock:
            conn = self._links[label]
        conn.sendall(text.encode('ascii') + b'\n')

    def expect(self, text, timeout=5.0):
        if text in self._seen:
            self._seen.remove(text)
            return
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(
                    'timed out waiting for event %r (seen so far: %r)'
                    % (text, self._seen))
            try:
                event = self._events.get(timeout=remaining)
            except queue.Empty:
                continue
            if event == text:
                return
            self._seen.append(event)

    def close(self):
        self._closed = True
        try:
            self._server.close()
        except OSError:
            pass
        with self._lock:
            links = list(self._links.values())
        for conn in links:
            try:
                conn.close()
            except OSError:
                pass


class ManagedLifecycleTest(unittest.TestCase):
    """Candidate failure, active-generation exit and successor takeover."""

    def setUp(self):
        self.hub = ControlHub()
        self.listener = ManagedListener(connection_limit=2)
        self.address = self.listener.address
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            try:
                client.close()
            except OSError:
                pass
        self.listener.close()
        self.hub.close()

    def connect(self):
        client = socket.create_connection(self.address, timeout=5)
        self.clients.append(client)
        return client

    def replace_async(self, label):
        box = {}

        def call():
            try:
                box['popen'] = self.listener.replace(FIXTURE, label, str(self.hub.port))
            except Exception as exc:  # asserted in the test body
                box['error'] = exc

        thread = threading.Thread(target=call, daemon=True)
        thread.start()
        return box, thread

    def complete_replace(self, label, box, thread):
        self.hub.expect('init ' + label)
        self.hub.reply(label, 'ok')
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive(), 'replace(%s) did not return' % label)
        self.assertNotIn('error', box)
        return box['popen']

    def assertConnectionOpen(self, conn):
        conn.setblocking(False)
        try:
            try:
                data = conn.recv(1, socket.MSG_PEEK)
            except BlockingIOError:
                return
            self.fail('connection is not open (recv returned %r)' % (data,))
        finally:
            conn.setblocking(True)
            conn.settimeout(5)

    def assertProcessGone(self, pid):
        self.assertTrue(wait_for(lambda: not process_alive(pid)),
                        'process %d still exists' % pid)

    def test_full_managed_lifecycle(self):
        # The first generation starts through the same managed entry.
        box, thread = self.replace_async('v1')
        v1 = self.complete_replace('v1', box, thread)
        self.assertEqual(self.listener.snapshot(), {
            'active': v1.pid, 'starting': None, 'draining': None, 'in_use': 0})

        # A connects and stalls after half a request.
        a = self.connect()
        a.sendall(b'AAA-first')
        self.hub.expect('half v1 1')
        self.assertEqual(self.listener.snapshot()['in_use'], 1)

        # Candidate 'bad' enters initialization but does not finish it.
        bad_box, bad_thread = self.replace_async('bad')
        self.hub.expect('init bad')
        snap = self.listener.snapshot()  # usable while a startup is waiting
        self.assertEqual(snap['active'], v1.pid)
        self.assertIsNotNone(snap['starting'])
        self.assertNotEqual(snap['starting'], v1.pid)
        bad_pid = snap['starting']

        # A second replacement while one is in progress is busy.
        with self.assertRaises(TransitionError) as caught:
            self.listener.replace(FIXTURE, 'extra', str(self.hub.port))
        self.assertEqual(caught.exception.reason, 'busy')

        # B is served by the old generation while the candidate is not ready.
        b = self.connect()
        b.sendall(b'BBB\n')
        self.assertEqual(read_line(b), b'v1:BBB\n')
        self.hub.expect('done v1 2')

        # The candidate's initialization fails actively.
        self.hub.reply('bad', 'fail boom')
        bad_thread.join(timeout=5)
        self.assertFalse(bad_thread.is_alive())
        self.assertEqual(bad_box['error'].reason, 'startup-failed')
        self.hub.expect('closed bad')
        self.assertProcessGone(bad_pid)
        snap = self.listener.snapshot()
        self.assertEqual(snap['active'], v1.pid)  # v1 keeps the receive right
        self.assertIsNone(snap['starting'])
        self.assertEqual(snap['in_use'], 1)
        self.assertConnectionOpen(a)

        # v2 takes over; A is still hanging and v1 is not done.
        box, thread = self.replace_async('v2')
        v2 = self.complete_replace('v2', box, thread)
        self.assertIsNone(v1.poll())
        snap = self.listener.snapshot()
        self.assertEqual(snap['active'], v2.pid)
        self.assertEqual(snap['draining'], v1.pid)
        self.assertEqual(snap['in_use'], 1)

        # C goes to v2 and stalls after half a request: no slots remain.
        c = self.connect()
        c.sendall(b'CCC-first')
        self.hub.expect('half v2 1')
        self.assertEqual(self.listener.snapshot()['in_use'], 2)

        # E connects and sends a full request; it waits in the kernel queue.
        e = self.connect()
        e.sendall(b'EEE\n')
        self.assertTrue(
            wait_for(lambda: listen_backlog_depth(self.address[1]) == 1),
            'E left the kernel listen queue instead of waiting for a slot')

        # Another replacement is busy and does not grow the process set.
        with self.assertRaises(TransitionError) as caught:
            self.listener.replace(FIXTURE, 'vX', str(self.hub.port))
        self.assertEqual(caught.exception.reason, 'busy')
        snap = self.listener.snapshot()
        self.assertEqual((snap['active'], snap['draining'], snap['starting']),
                         (v2.pid, v1.pid, None))

        # The active generation is really terminated mid-request.
        v2.kill()
        self.assertEqual(read_line(c), b'')  # C dropped with its half-read request
        self.assertTrue(wait_for(lambda: self.listener.snapshot()['active'] is None))
        snap = self.listener.snapshot()
        self.assertIsNone(snap['active'])
        self.assertEqual(snap['draining'], v1.pid)
        self.assertEqual(snap['in_use'], 1)  # A still occupies one slot
        self.assertEqual(listen_backlog_depth(self.address[1]), 1)  # E still queued
        self.assertConnectionOpen(e)

        # v3 takes over; the queued E is served at the unchanged address.
        box, thread = self.replace_async('v3')
        v3 = self.complete_replace('v3', box, thread)
        self.assertEqual(self.listener.address, self.address)
        self.assertEqual(read_line(e), b'v3:EEE\n')
        self.hub.expect('done v3 1')
        self.assertTrue(wait_for(lambda: listen_backlog_depth(self.address[1]) == 0))

        # v3 keeps serving brand new requests.
        f = self.connect()
        f.sendall(b'FFF\n')
        self.assertEqual(read_line(f), b'v3:FFF\n')
        self.hub.expect('done v3 2')

        # Completing A lets the draining v1 exit on its own; slots are freed.
        a.sendall(b'-rest\n')
        self.assertEqual(read_line(a), b'v1:AAA-first-rest\n')
        self.hub.expect('closed v1')
        self.assertEqual(v1.wait(timeout=5), 0)
        self.assertTrue(wait_for(lambda: self.listener.snapshot()['draining'] is None))
        self.assertTrue(wait_for(lambda: self.listener.snapshot()['in_use'] == 0))

        # close() terminates and reaps the remaining generation and the port.
        self.listener.close()
        self.assertIsNotNone(v3.poll())
        self.assertProcessGone(v3.pid)
        with self.assertRaises(OSError):
            socket.create_connection(self.address, timeout=2)
        self.listener.close()  # repeated close is safe
        with self.assertRaises(RuntimeError):
            self.listener.replace(FIXTURE, 'late', str(self.hub.port))


class ManagedStartupTimeoutTest(unittest.TestCase):
    def test_startup_timeout_reclaims_the_candidate(self):
        hub = ControlHub()
        try:
            with ManagedListener(connection_limit=2) as listener:
                box = {}

                def call():
                    try:
                        listener.replace(FIXTURE, 'slow', str(hub.port), timeout=0.5)
                    except TransitionError as exc:
                        box['error'] = exc

                thread = threading.Thread(target=call, daemon=True)
                thread.start()
                hub.expect('init slow')  # initialize() started, never finishes
                thread.join(timeout=5)
                self.assertFalse(thread.is_alive())
                self.assertEqual(box['error'].reason, 'startup-timeout')
                hub.expect('closed slow')  # candidate was terminated and reaped
                self.assertIsNone(listener.snapshot()['starting'])

                # The freed slot takes a fresh generation right away.
                box2 = {}

                def call2():
                    box2['popen'] = listener.replace(FIXTURE, 'v1', str(hub.port))

                thread2 = threading.Thread(target=call2, daemon=True)
                thread2.start()
                hub.expect('init v1')
                hub.reply('v1', 'ok')
                thread2.join(timeout=5)
                self.assertIn('popen', box2)
                self.assertEqual(listener.snapshot()['active'], box2['popen'].pid)
        finally:
            hub.close()


class ManagedValidationTest(unittest.TestCase):
    def test_constructor_rejects_bad_limits(self):
        for bad in (True, False, 2.0, '2', None):
            with self.assertRaises(TypeError):
                ManagedListener(connection_limit=bad)
            with self.assertRaises(TypeError):
                ManagedListener(backlog=bad)
        for bad in (0, 9, -3):
            with self.assertRaises(ValueError):
                ManagedListener(connection_limit=bad)
        for bad in (0, 33, -1):
            with self.assertRaises(ValueError):
                ManagedListener(backlog=bad)
        with ManagedListener(backlog=1, connection_limit=1):
            pass
        with ManagedListener(backlog=32, connection_limit=8):
            pass

    def test_replace_rejects_bad_arguments(self):
        with ManagedListener() as listener:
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
            self.assertEqual(listener.snapshot(), {
                'active': None, 'starting': None, 'draining': None, 'in_use': 0})

    def test_close_is_idempotent_and_blocks_replace(self):
        listener = ManagedListener()
        listener.close()
        listener.close()
        with self.assertRaises(RuntimeError):
            listener.replace(FIXTURE, 'late')


class ManagedWorkerScriptTest(unittest.TestCase):
    def test_repo_worker_serves_managed_generations_with_same_protocol(self):
        with ManagedListener(connection_limit=2) as listener:
            first = listener.replace(WORKER, 'wm1')
            with socket.create_connection(listener.address, timeout=5) as client:
                client.sendall(b'hello\n')
                self.assertEqual(read_line(client), b'wm1:hello\n')
            with socket.create_connection(listener.address, timeout=5) as client:
                client.sendall(b'no newline')
                client.shutdown(socket.SHUT_WR)
                self.assertEqual(read_line(client), b'ERR framing\n')
            second = listener.replace(WORKER, 'wm2')
            self.assertEqual(first.wait(timeout=5), 0)  # drained: nothing left
            with socket.create_connection(listener.address, timeout=5) as client:
                client.sendall(b'again\n')
                self.assertEqual(read_line(client), b'wm2:again\n')
            self.assertIsNone(second.poll())  # managed workers stay available


if __name__ == '__main__':
    unittest.main()
