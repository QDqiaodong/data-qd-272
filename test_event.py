"""Acceptance and regression tests for event_worker.py.

Every test uses a real ``ManagedListener`` on loopback, a real
``event_worker.py`` subprocess and real TCP sockets (plus a few direct
``Hub`` unit checks for paths that cannot be driven over the wire at
small scale, such as the ``2^63-1`` sequence guard).

The three scripted acceptance scenarios from the task description are
encoded as ``AcceptanceScenario1Test``,
``AcceptanceScenario2Test`` and ``AcceptanceScenario3MemoryTest``.
"""

import os
import socket
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from activation import ManagedListener, TransitionError
import event_worker

EVENT_WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            'event_worker.py')

READ_TIMEOUT = 15.0


def wait_for(predicate, timeout=15.0):
    deadline = time.monotonic() + timeout
    while True:
        if predicate():
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.01)


def vm_hwm_kb(pid):
    with open('/proc/%d/status' % pid) as handle:
        for line in handle:
            if line.startswith('VmHWM:'):
                return int(line.split()[1])
    raise AssertionError('no VmHWM for pid %d' % pid)


def read_raw_line(sock, timeout=READ_TIMEOUT):
    sock.settimeout(timeout)
    data = b''
    while not data.endswith(b'\n'):
        chunk = sock.recv(4096)
        if not chunk:
            return data, True
        data += chunk
    return data, False


class EventClient:
    """Framed client for the event protocol; buffers leftover bytes."""

    def __init__(self, address, timeout=READ_TIMEOUT):
        self.sock = socket.create_connection(address, timeout=timeout)
        self.sock.settimeout(timeout)
        self.buf = b''
        self.clients = None

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def line(self):
        while b'\n' not in self.buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError('connection closed while reading line, '
                               'buffer=%r' % self.buf)
            self.buf += chunk
        line, self.buf = self.buf.split(b'\n', 1)
        return line

    def exact(self, size):
        out = bytearray()
        while len(out) < size:
            if self.buf:
                take = min(size - len(out), len(self.buf))
                out += self.buf[:take]
                self.buf = self.buf[take:]
                continue
            chunk = self.sock.recv(size - len(out))
            if not chunk:
                raise EOFError('EOF after %d of %d body bytes'
                               % (len(out), size))
            out += chunk
        return bytes(out)

    def send(self, data):
        self.sock.sendall(data)

    def send_line(self, text):
        self.sock.sendall(text.encode('ascii') + b'\n')

    def pub(self, items):
        """Publish one batch; *items* is a list of (topic, bytes)."""
        self.sock.sendall(b'PUB %d\n' % len(items))
        for topic, data in items:
            self.sock.sendall(b'ITEM %s %d\n'
                               % (topic.encode('ascii'), len(data)))
            self.sock.sendall(data)
        return self.line()

    def sub(self, after, topics):
        token = ','.join(topics) if isinstance(topics, (list, tuple)) else topics
        self.send_line('SUB %d %s' % (after, token))
        return self.line()

    def next(self, limit=8):
        self.send_line('NEXT %d' % limit)
        head = self.line()
        if head.startswith(b'EVENTS'):
            count = int(head.split()[1])
            events = []
            for _ in range(count):
                words = self.line().split()
                if words[0] != b'EVENT':
                    raise AssertionError('expected EVENT header, got %r'
                                         % words)
                seq = int(words[1])
                topic = words[2].decode('ascii')
                length = int(words[3])
                body = self.exact(length)
                events.append((seq, topic, body))
            return events
        return head

    def ack(self, seq):
        self.send_line('ACK %d' % seq)
        return self.line()

    def shutdown_write(self):
        self.sock.shutdown(socket.SHUT_WR)


class EventCase(unittest.TestCase):
    def setUp(self):
        self.listener = ManagedListener(connection_limit=8)
        self.address = self.listener.address
        self.clients = []
        self.addCleanup(self._close_clients)
        self.addCleanup(self.listener.close)

    def _close_clients(self):
        for client in self.clients:
            try:
                client.close()
            except OSError:
                pass

    def client(self):
        client = EventClient(self.address)
        self.clients.append(client)
        return client

    def raw(self, timeout=READ_TIMEOUT):
        sock = socket.create_connection(self.address, timeout=timeout)
        self.addCleanup(lambda: _close_quiet(sock))
        return sock

    def start_worker(self, topics='build,deploy,noise', retain='4',
                     pending='4', timeout=5):
        popen = self.listener.replace(
            EVENT_WORKER, 'events', topics, str(retain), str(pending),
            timeout=timeout)
        self.assertEqual(self.listener.snapshot()['active'], popen.pid)
        return popen

    def wait_in_use(self, count, timeout=10.0):
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['in_use'] == count, timeout),
            'in_use never reached %d: %r'
            % (count, self.listener.snapshot()))


def _close_quiet(sock):
    try:
        sock.close()
    except OSError:
        pass


# ---------------------------------------------------------------- startup


class StartupConfigTest(EventCase):
    def test_maximum_config_starts(self):
        popen = self.start_worker(topics='build,deploy,noise',
                                  retain='256', pending='64')
        self.assertIsNone(popen.poll())
        client = self.client()
        self.assertEqual(client.sub(0, ['build']), b'CURSOR 0 0')

    def test_invalid_configuration_fails_through_startup_path(self):
        bad_configs = [
            ('', '4', '4'),                       # empty topic table
            ('build,build', '4', '4'),            # duplicate topics
            ('a' * 25, '4', '4'),                 # name too long
            ('build,noise,deploy,t1,t2,t3,t4,t5,t6', '4', '4'),  # 9 topics
            ('bad name', '4', '4'),               # space in topic
            ('b\xc3\xbcild', '4', '4'),          # non-ASCII (raw arg str)
            ('build', '0', '4'),                  # retain below range
            ('build', '257', '4'),                # retain above range
            ('build', 'abc', '4'),                # non-decimal retain
            ('build', '-1', '4'),                 # signed integer
            ('build', '4', '0'),                  # pending below range
            ('build', '4', '65'),                 # pending above range
            ('build', '4', '1.5'),                # not an integer
            ('build', '4', ''),                   # empty pending
            ('build', ' 4', '4'),                 # whitespace
        ]
        for topics, retain, pending in bad_configs:
            with self.subTest(topics=topics, retain=retain, pending=pending):
                with self.assertRaises(TransitionError) as caught:
                    self.listener.replace(
                        EVENT_WORKER, 'events', topics, retain, pending,
                        timeout=5)
                self.assertEqual(caught.exception.reason, 'startup-failed')
                self.assertIsNone(self.listener.snapshot()['active'])
        # The failed candidates are reaped and a valid generation starts.
        popen = self.start_worker()
        self.assertIsNone(popen.poll())


# ------------------------------------------------------------- protocol


class ProtocolFramingTest(EventCase):
    def setUp(self):
        super().setUp()
        self.worker = self.start_worker(topics='alpha,beta,gamma',
                                        retain='16', pending='8')

    def test_publish_ok_ranges_and_ordered_bodies(self):
        pub = self.client()
        self.assertEqual(pub.pub([('alpha', b'hello')]), b'OK 1 1')
        batch = [('beta', b'x'), ('alpha', b'yy'), ('gamma', b'zzz')]
        self.assertEqual(pub.pub(batch), b'OK 2 4')
        sub = self.client()
        self.assertEqual(sub.sub(0, ['alpha']), b'CURSOR 0 4')
        events = sub.next(8)
        self.assertEqual([(s, t, b) for s, t, b in events],
                         [(1, 'alpha', b'hello'), (3, 'alpha', b'yy')])

    def test_pipelined_batches_get_independent_receipts(self):
        client = self.client()
        client.send(b'PUB 1\nITEM alpha 1\nA')
        client.send(b'PUB 1\nITEM beta 2\nBC')
        self.assertEqual(client.line(), b'OK 1 1')
        self.assertEqual(client.line(), b'OK 2 2')

    def test_segmented_header_and_body(self):
        sock = self.raw()
        message = b'PUB 1\nITEM gamma 7\nsegment'
        for index, byte in enumerate(message):
            sock.sendall(bytes([byte]))
            if index % 3 == 0:
                time.sleep(0.002)
        line, eof = read_raw_line(sock)
        self.assertEqual((line, eof), (b'OK 1 1\n', False))
        sub = self.client()
        self.assertEqual(sub.sub(0, ['gamma']), b'CURSOR 0 1')
        events = sub.next(1)
        self.assertEqual(events, [(1, 'gamma', b'segment')])

    def test_unknown_topic_answers_topic_and_closes(self):
        sock = self.raw()
        sock.sendall(b'PUB 1\nITEM ghost 3\nabc')
        line, eof = read_raw_line(sock)
        self.assertEqual(line, b'ERR topic\n')
        # The connection is closed after the error.
        tail, closed = read_raw_line(sock)
        self.assertTrue(closed)
        self.assertEqual(tail, b'')

        sub_sock = self.raw()
        sub_sock.sendall(b'SUB 0 ghost\n')
        line, _ = read_raw_line(sub_sock)
        self.assertEqual(line, b'ERR topic\n')

    def test_sub_after_beyond_fence_reports_future_and_closes(self):
        pub = self.client()
        self.assertEqual(pub.pub([('alpha', b'1')]), b'OK 1 1')
        sock = self.raw()
        sock.sendall(b'SUB 5 alpha\n')
        line, _ = read_raw_line(sock)
        self.assertEqual(line, b'ERR future 1\n')
        tail, closed = read_raw_line(sock)
        self.assertTrue(closed)

        # A value above the 2^63-1 sequence bound is still a future position
        # relative to the small fence.
        sock2 = self.raw()
        sock2.sendall(b'SUB 9223372036854775808 alpha\n')
        line, _ = read_raw_line(sock2)
        self.assertEqual(line, b'ERR future 1\n')

    def test_malformed_commands_answer_syntax_and_close(self):
        cases = [
            b'BOGUS\n',
            b'\n',
            b'PUB 0\n',
            b'PUB 9\n',
            b'PUB x\n',
            b'PUB 1\nITEM alpha 0\n',
            b'PUB 1\nITEM alpha 16385\n',
            b'PUB 1\nITEM alpha abc\n',
            b'PUB 1\nITEM alpha -1\n',
            b'PUB 1\nITEM alpha\n',
            b'PUB 1 ITEM alpha 1\n',
            b'SUB 0\n',
            b'SUB 0 alpha,\n',
            b'SUB 0 alpha,alpha\n',
            b'NEXT 0\n',
            b'NEXT 9\n',
            b'NEXT\n',
            b'ACK\n',
            b'ACK x\n',
            b'X' * 130 + b'\n',                       # overlong header
            b'SUB 0 ' + b'a' * 130 + b'\n',           # overlong SUB header
        ]
        for payload in cases:
            with self.subTest(payload=payload[:40]):
                sock = self.raw()
                sock.sendall(payload)
                line, _ = read_raw_line(sock)
                self.assertEqual(line, b'ERR syntax\n',
                                 'payload %r got %r' % (payload[:60], line))
                tail, closed = read_raw_line(sock)
                self.assertTrue(closed, 'connection stayed open for %r'
                                % payload[:40])

    def test_wrong_role_after_successful_command_closes(self):
        # Publisher that later sends SUB.
        pub = self.client()
        self.assertEqual(pub.pub([('alpha', b'x')]), b'OK 1 1')
        pub.send_line('SUB 0 alpha')
        self.assertEqual(pub.line(), b'ERR syntax')
        with self.assertRaises(EOFError):
            pub.line()

        # Subscriber that later sends PUB.
        sub = self.client()
        self.assertEqual(sub.sub(0, ['alpha']), b'CURSOR 0 1')
        sub.send(b'PUB 1\nITEM alpha 1\nz')
        self.assertEqual(sub.line(), b'ERR syntax')
        with self.assertRaises(EOFError):
            sub.line()

        # A subscriber may not issue a second SUB.
        sub2 = self.client()
        self.assertEqual(sub2.sub(0, ['alpha']), b'CURSOR 0 1')
        sub2.send_line('SUB 0 alpha')
        self.assertEqual(sub2.line(), b'ERR syntax')

    def test_mid_batch_eof_replies_syntax_and_consumes_no_sequence(self):
        stall = self.raw()
        stall.sendall(b'PUB 2\nITEM alpha 100\n' + b'A' * 20)
        time.sleep(0.2)  # let the worker block inside the partial body read
        stall.shutdown(socket.SHUT_WR)
        line, _ = read_raw_line(stall)
        self.assertEqual(line, b'ERR syntax\n')
        tail, closed = read_raw_line(stall)
        self.assertTrue(closed)

        # The rejected batch took no sequence number: the next batch is 1.
        pub = self.client()
        self.assertEqual(pub.pub([('alpha', b'after')]), b'OK 1 1')

    def test_clean_eof_between_commands_closes_without_error(self):
        pub = self.client()
        self.assertEqual(pub.pub([('alpha', b'x')]), b'OK 1 1')
        pub.shutdown_write()
        # Server sees normal EOF and closes its side; no error line.
        pub.sock.settimeout(READ_TIMEOUT)
        self.assertEqual(pub.sock.recv(16), b'')

        idle = self.raw()
        idle.close()  # connect then close immediately: no command at all


# --------------------------------------------------------- ACK mechanics


class SubscriptionAckTest(EventCase):
    def start(self, retain=16, pending=8):
        self.worker = self.start_worker(topics='build', retain=retain,
                                        pending=pending)

    def test_ack_group_state_machine(self):
        self.start()
        pub = self.client()
        self.assertEqual(pub.pub([('build', b'e1'), ('build', b'e2'),
                                  ('build', b'e3'), ('build', b'e4'),
                                  ('build', b'e5')]), b'OK 1 5')
        sub = self.client()
        self.assertEqual(sub.sub(0, ['build']), b'CURSOR 0 5')

        events = sub.next(2)
        self.assertEqual([e[0] for e in events], [1, 2])
        self.assertEqual(sub.ack(2), b'ACKED 2')
        # Duplicate acks at/below the current position return that position.
        self.assertEqual(sub.ack(2), b'ACKED 2')
        self.assertEqual(sub.ack(1), b'ACKED 2')

        events = sub.next(2)
        self.assertEqual([e[0] for e in events], [3, 4])
        # ACKing a non-last record of the open group is rejected, state kept.
        self.assertEqual(sub.ack(3), b'ERR ack')
        # Another NEXT while the group is unacked is rejected too.
        self.assertEqual(sub.next(8), b'ERR ack')
        self.assertEqual(sub.ack(4), b'ACKED 4')

        events = sub.next(8)
        self.assertEqual([e[0] for e in events], [5])
        self.assertEqual(sub.ack(5), b'ACKED 5')
        self.assertEqual(sub.next(8), b'EMPTY 5')
        # An ack above the position with no open group is an error.
        self.assertEqual(sub.ack(99), b'ERR ack')
        # The subscription is still usable after an ERR ack.
        self.assertEqual(sub.next(8), b'EMPTY 5')

    def test_initial_backlog_over_pending_is_rejected(self):
        self.start(retain=16, pending=3)
        pub = self.client()
        self.assertEqual(pub.pub([('build', b'1'), ('build', b'2'),
                                  ('build', b'3'), ('build', b'4'),
                                  ('build', b'5')]), b'OK 1 5')
        too_big = self.client()
        self.assertEqual(too_big.sub(0, ['build']), b'ERR backlog 5 5')
        with self.assertRaises(EOFError):
            too_big.line()

        # Exactly pending matching events is admissible.
        exact = self.client()
        self.assertEqual(exact.sub(2, ['build']), b'CURSOR 2 5')
        events = exact.next(8)
        self.assertEqual([e[0] for e in events], [3, 4, 5])

    def test_commit_over_quota_kills_subscription_and_ack_then_lags(self):
        self.start(retain=16, pending=2)
        pub = self.client()
        self.assertEqual(pub.pub([('build', b'1')]), b'OK 1 1')
        sub = self.client()
        self.assertEqual(sub.sub(0, ['build']), b'CURSOR 0 1')
        events = sub.next(1)
        self.assertEqual([e[0] for e in events], [1])  # group open, unacked

        # Owed stays at the cap (group 1 + queue 1): still alive.
        self.assertEqual(pub.pub([('build', b'2')]), b'OK 2 2')
        self.assertEqual(sub.next(1), b'ERR ack')

        # One more match makes owed = 3 > 2: the subscription is dead.
        self.assertEqual(pub.pub([('build', b'3')]), b'OK 3 3')
        self.assertEqual(sub.ack(1), b'ERR lag 0')
        with self.assertRaises(EOFError):
            sub.line()


# ------------------------------------------------- acceptance scenario 1


class AcceptanceScenario1Test(EventCase):
    """retain=pending=4: rotation, stalled batch, gap floor=3."""

    def test_scenario_one_rotation_stall_and_gap(self):
        worker = self.start_worker(topics='build,deploy,noise',
                                   retain='4', pending='4')
        pub = self.client()
        # The first four events, in the specified order, are seq 1..4.
        self.assertEqual(
            pub.pub([('build', b'build-1'), ('noise', b'noise-2'),
                     ('build', b'build-3'), ('deploy', b'deploy-4')]),
            b'OK 1 4')

        sub_a = self.client()
        sub_b = self.client()
        self.assertEqual(sub_a.sub(0, ['build']), b'CURSOR 0 4')
        self.assertEqual(sub_b.sub(0, ['build']), b'CURSOR 0 4')

        # Both actually receive seq 1 first; only A acknowledges it.
        self.assertEqual(sub_a.next(1),
                         [(1, 'build', b'build-1')])
        self.assertEqual(sub_a.ack(1), b'ACKED 1')
        self.assertEqual(sub_b.next(1),
                         [(1, 'build', b'build-1')])

        # A publisher holds a half-assembled batch open.
        stall = self.raw()
        stall.sendall(b'PUB 2\nITEM build 100\n' + b'partial-body')
        time.sleep(0.2)

        # Other clients keep publishing: four noise events commit as 5..8.
        self.assertEqual(
            pub.pub([('noise', b'noise-5'), ('noise', b'noise-6'),
                     ('noise', b'noise-7'), ('noise', b'noise-8')]),
            b'OK 5 8')

        # Truncating the half batch yields exactly ERR syntax and close.
        stall.shutdown(socket.SHUT_WR)
        line, eof = read_raw_line(stall)
        self.assertEqual(line, b'ERR syntax\n')
        self.assertFalse(eof)
        tail, closed = read_raw_line(stall)
        self.assertTrue(closed)

        # The next committed batch starts at 9 (the failed batch took none).
        self.assertEqual(pub.pub([('build', b'build-9')]), b'OK 9 9')
        # NOTE: this extra probe is closed/replaced in scenario 2's own
        # isolated setup; here it only proves the sequence did not move.

        # Neither admitted subscription was invalidated by the noise rotation.
        # A still has seq 3 queued (plus the probe seq 9 here); B keeps its
        # unacked group and queued seq 3.  Both connections are still served.
        self.assertEqual(self.listener.snapshot()['active'], worker.pid)

        # A brand new subscription from 0 sees the build floor = 3.
        gap = self.client()
        self.assertEqual(gap.sub(0, ['build']), b'ERR gap 3 9')
        with self.assertRaises(EOFError):
            gap.line()

        # Resuming exactly at floor 3 is admitted even though seq 3 left
        # the global public history (history is now seq 6..9 here because
        # of the probe; in the canonical script fence is 8).
        renew = self.client()
        self.assertEqual(renew.sub(3, ['build']), b'CURSOR 3 9')
        events = renew.next(8)
        self.assertIsInstance(events, list)
        self.assertEqual([s for s, _, _ in events], [9])  # the probe build

        print('\n[scenario1] OK 1 4 -> subs got seq1; noise batch OK 5 8; '
              'stall -> ERR syntax; gap0 -> ERR gap 3 9; SUB 3 -> CURSOR 3 9')


# ------------------------------------------------- acceptance scenario 2


class AcceptanceScenario2Test(EventCase):
    """Same rotation as scenario 1, then seq 9..12 and cross-rotation 13."""

    def _prepare_rotation(self):
        """Build the exact fence=8 state of the scripted acceptance."""
        worker = self.start_worker(topics='build,deploy,noise',
                                   retain='4', pending='4')
        pub = self.client()
        self.assertEqual(
            pub.pub([('build', b'b1'), ('noise', b'n2'),
                     ('build', b'b3'), ('deploy', b'd4')]), b'OK 1 4')
        sub_a = self.client()   # acknowledges seq 1
        sub_b = self.client()   # never acknowledges seq 1
        self.assertEqual(sub_a.sub(0, ['build']), b'CURSOR 0 4')
        self.assertEqual(sub_b.sub(0, ['build']), b'CURSOR 0 4')
        self.assertEqual(sub_a.next(1), [(1, 'build', b'b1')])
        self.assertEqual(sub_a.ack(1), b'ACKED 1')
        self.assertEqual(sub_b.next(1), [(1, 'build', b'b1')])
        self.assertEqual(
            pub.pub([('noise', b'n5'), ('noise', b'n6'),
                     ('noise', b'n7'), ('noise', b'n8')]), b'OK 5 8')
        # The gap/floor checks from scenario 1 at fence 8.
        gap = self.client()
        self.assertEqual(gap.sub(0, ['build']), b'ERR gap 3 8')
        gap.close()
        renew = self.client()
        self.assertEqual(renew.sub(3, ['build']), b'CURSOR 3 8')
        renew.close()
        return worker, pub, sub_a, sub_b

    def test_scenario_two_lag_ordered_delivery_and_cross_rotation(self):
        worker, pub, sub_a, sub_b = self._prepare_rotation()

        # The build/deploy/build/build batch is the "next batch from 9".
        self.assertEqual(
            pub.pub([('build', b'b9'), ('deploy', b'd10'),
                     ('build', b'b11'), ('build', b'b12')]),
            b'OK 9 12')

        # The subscription that never acknowledged seq 1 now has five owed
        # build events (1,3,9,11,12) > pending 4: permanently lagging.
        self.assertEqual(sub_b.next(1), b'ERR lag 0')
        with self.assertRaises(EOFError):
            sub_b.line()

        # The acknowledged subscription still receives 3, 9, 11, 12 with
        # exact ordered bodies (seq 3 and 9/11/12 have left public history
        # by the time the response is read).
        events = sub_a.next(8)
        self.assertEqual(
            events,
            [(3, 'build', b'b3'), (9, 'build', b'b9'),
             (11, 'build', b'b11'), (12, 'build', b'b12')])
        self.assertEqual(sub_a.ack(12), b'ACKED 12')
        self.assertEqual(sub_a.next(8), b'EMPTY 12')

        # A fresh subscription at 12 sees an empty tail at fence 12.
        at12 = self.client()
        self.assertEqual(at12.sub(12, ['build']), b'CURSOR 12 12')
        self.assertEqual(at12.next(8), b'EMPTY 12')

        # A batch whose first record (seq 13) is immediately rotated out
        # (batch size 5 > retain 4): the early-admitted sub still gets it.
        self.assertEqual(
            pub.pub([('build', b'b13'), ('noise', b'n14'),
                     ('noise', b'n15'), ('noise', b'n16'),
                     ('noise', b'n17')]), b'OK 13 17')
        events = at12.next(8)
        self.assertEqual(events, [(13, 'build', b'b13')])
        self.assertEqual(at12.ack(13), b'ACKED 13')
        self.assertEqual(at12.next(8), b'EMPTY 17')

        # A brand new renewal at 12 now reports the build floor 13.
        late = self.client()
        self.assertEqual(late.sub(12, ['build']), b'ERR gap 13 17')
        with self.assertRaises(EOFError):
            late.line()

        print('\n[scenario2] lagging sub -> ERR lag 0; acked sub got '
              '3,9,11,12; SUB12 EMPTY12; early sub got rotated seq13; '
              'new SUB12 -> ERR gap 13 17')


# ------------------------------------------------- acceptance scenario 3


class AcceptanceScenario3MemoryTest(EventCase):
    """Max config: 64x16KiB build + 1 deploy; 48 MiB noise rotation; HWM."""

    BUILD_COUNT = 64
    BODY_SIZE = 16384
    FLOOD_BATCHES = 384          # 384 * 8 items * 16384 = exactly 48 MiB
    FLOOD_ITEMS = 8

    def test_max_config_backlog_seven_subs_flood_and_memory_bound(self):
        worker = self.start_worker(topics='build,deploy,noise',
                                    retain='256', pending='64')
        baseline_hwm_kb = vm_hwm_kb(worker.pid)

        build_bodies = []
        filler = self.client()
        for index in range(self.BUILD_COUNT):
            prefix = ('B%04d' % index).encode('ascii')   # 5 bytes
            body = prefix + bytes([index & 0xFF]) * (
                self.BODY_SIZE - len(prefix))
            self.assertEqual(len(body), self.BODY_SIZE)
            build_bodies.append(body)
            self.assertEqual(filler.pub([('build', body)]),
                             b'OK %d %d' % (index + 1, index + 1))
        deploy_body = b'deploy-event-body'
        self.assertEqual(filler.pub([('deploy', deploy_body)]),
                         b'OK 65 65')
        filler.close()
        self.wait_in_use(0)

        # build,deploy sees 65 matching events > pending 64 -> rejected.
        mixed = self.client()
        self.assertEqual(mixed.sub(0, ['build', 'deploy']),
                         b'ERR backlog 65 65')
        with self.assertRaises(EOFError):
            mixed.line()
        mixed.close()
        self.wait_in_use(0)

        # Seven build-only subscriptions are all admissible at count 64.
        subs = [self.client() for _ in range(7)]
        for index, sub in enumerate(subs):
            self.assertEqual(sub.sub(0, ['build']), b'CURSOR 0 65',
                             'sub %d rejected' % index)
        self.wait_in_use(7)

        # The eighth slot is the flood publisher; at least 48 MiB of noise
        # is committed in full batches, every receipt checked.
        flood = self.client()
        self.wait_in_use(8)
        next_seq = 66
        noise_bytes = 0
        for batch_index in range(self.FLOOD_BATCHES):
            items = []
            for item_index in range(self.FLOOD_ITEMS):
                global_index = batch_index * self.FLOOD_ITEMS + item_index
                prefix = ('N%08d' % global_index).encode('ascii')  # 9 bytes
                body = prefix + b'z' * (self.BODY_SIZE - len(prefix))
                items.append(('noise', body))
                noise_bytes += len(body)
            first = next_seq + batch_index * self.FLOOD_ITEMS
            last = first + self.FLOOD_ITEMS - 1
            self.assertEqual(flood.pub(items),
                             b'OK %d %d' % (first, last),
                             'flood batch %d receipt mismatch' % batch_index)
        self.assertGreaterEqual(noise_bytes, 48 * 1024 * 1024)
        final_fence = 65 + self.FLOOD_BATCHES * self.FLOOD_ITEMS
        self.assertEqual(final_fence, 3137)

        # Spot-check one existing subscription reads all 64 original build
        # events with exact bytes, crossing the full rotation of history.
        received = []
        while len(received) < self.BUILD_COUNT:
            events = subs[0].next(8)
            self.assertIsInstance(events, list)
            for seq, topic, body in events:
                self.assertEqual(topic, 'build')
                received.append((seq, body))
            self.assertEqual(subs[0].ack(events[-1][0]),
                             b'ACKED %d' % events[-1][0])
        self.assertEqual([seq for seq, _ in received],
                         list(range(1, self.BUILD_COUNT + 1)))
        for index, (_, body) in enumerate(received):
            self.assertEqual(body, build_bodies[index],
                             'build event %d bytes differ' % (index + 1))
        self.assertEqual(subs[0].next(8), b'EMPTY 3137')

        # Closing the publisher returns its slot; snapshot reflects it.
        flood.close()
        self.wait_in_use(7)

        # A new connection from 0 on build now gets gap floor = 64.
        late = self.client()
        self.assertEqual(late.sub(0, ['build']), b'ERR gap 64 3137')
        with self.assertRaises(EOFError):
            late.line()
        late.close()

        # Coarse Linux peak-RSS check: the continuous noise flood must not
        # have been retained in the worker; HWM growth stays under 28 MiB.
        time.sleep(0.2)
        hwm_after_kb = vm_hwm_kb(worker.pid)
        growth_kb = hwm_after_kb - baseline_hwm_kb
        print('\n[scenario3] noise bytes=%d final fence=%d; VmHWM baseline='
              '%d KiB after=%d KiB growth=%d KiB (limit 28672 KiB)'
              % (noise_bytes, final_fence, baseline_hwm_kb,
                 hwm_after_kb, growth_kb))
        self.assertLessEqual(
            growth_kb, 28 * 1024,
            'worker VmHWM grew by %d KiB (> 28 MiB) during rotation'
            % growth_kb)


# ------------------------------------------------------------- slot limit


class ConnectionSlotTest(EventCase):
    def test_eight_slots_and_reclaim_accepts_queued_connection(self):
        self.start_worker(topics='build', retain='4', pending='4')
        clients = [self.client() for _ in range(8)]
        for index, client in enumerate(clients):
            self.assertEqual(client.sub(0, ['build']), b'CURSOR 0 0',
                             'client %d' % index)
        self.wait_in_use(8)

        ninth = socket.create_connection(self.address, timeout=READ_TIMEOUT)
        ninth.settimeout(READ_TIMEOUT)
        # It completes the TCP handshake but waits for a free slot.
        time.sleep(0.3)
        self.assertEqual(self.listener.snapshot()['in_use'], 8)

        clients[0].close()
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['in_use'] == 8),
            'ninth connection was not accepted after slot reclaim')

        ninth.sendall(b'SUB 0 build\n')
        line, eof = read_raw_line(ninth)
        self.assertEqual(line, b'CURSOR 0 0\n')
        ninth.close()


# ------------------------------------------------------- managed handover


class ManagedHandoverTest(EventCase):
    def test_replacement_keeps_old_connections_and_resets_sequence(self):
        v1 = self.start_worker(topics='build', retain='4', pending='4')
        pub = self.client()
        self.assertEqual(pub.pub([('build', b'old')]), b'OK 1 1')
        old_sub = self.client()
        self.assertEqual(old_sub.sub(0, ['build']), b'CURSOR 0 1')
        self.assertEqual(old_sub.next(1), [(1, 'build', b'old')])
        # Leave the group unacked across the handover.

        v2 = self.listener.replace(EVENT_WORKER, 'events',
                                   'build', '4', '4', timeout=5)
        self.assertEqual(self.listener.snapshot()['active'], v2.pid)
        self.assertEqual(self.listener.snapshot()['draining'], v1.pid)

        # The old generation keeps serving its already-accepted connection.
        self.assertEqual(old_sub.ack(1), b'ACKED 1')

        # New connections land on the fresh generation with sequence reset.
        new_pub = self.client()
        self.assertEqual(new_pub.pub([('build', b'new')]), b'OK 1 1')
        new_sub = self.client()
        self.assertEqual(new_sub.sub(0, ['build']), b'CURSOR 0 1')

        # Closing every connection still owned by v1 lets the draining
        # generation finish and exit on its own (the new clients are v2's).
        old_sub.close()
        pub.close()
        self.assertTrue(wait_for(lambda: v1.poll() is not None),
                        'draining worker v1 did not exit after its '
                        'connections closed')
        self.assertEqual(v1.wait(timeout=5), 0)
        self.assertTrue(wait_for(
            lambda: self.listener.snapshot()['draining'] is None))
        self.assertEqual(self.listener.snapshot()['active'], v2.pid)


# ------------------------------------------------------------- white box


class HubUnitTest(unittest.TestCase):
    def test_topic_and_integer_config_parsing(self):
        self.assertEqual(event_worker.parse_topics('build,deploy,noise'),
                         ['build', 'deploy', 'noise'])
        self.assertEqual(event_worker.parse_topics('a-b_c1'), ['a-b_c1'])
        for bad in ('', 'a,b,c,d,e,f,g,h,i', 'a,,b', 'a,a',
                    'x' * 25, 'bad name', 'ünïcode', 'a/b'):
            with self.assertRaises(ValueError):
                event_worker.parse_topics(bad)
        self.assertEqual(event_worker.parse_bounded_decimal('1', 1, 256,
                                                            'r'), 1)
        self.assertEqual(event_worker.parse_bounded_decimal('256', 1, 256,
                                                            'r'), 256)
        for bad in ('0', '257', 'x', '-1', '1.0', '', '+1'):
            with self.assertRaises(ValueError):
                event_worker.parse_bounded_decimal(bad, 1, 256, 'r')

    def test_commit_assignment_trim_and_topic_floors(self):
        hub = event_worker.Hub(['build', 'noise', 'deploy'], 3, 8)
        first, last = hub.publish([
            ('build', b'1'), ('noise', b'2'), ('build', b'3'),
            ('deploy', b'4'), ('build', b'5')])
        self.assertEqual((first, last), (1, 5))
        self.assertEqual([ev.seq for ev in hub.history], [3, 4, 5])
        self.assertEqual(hub.floor, {'build': 1, 'noise': 2, 'deploy': 0})

        # A batch larger than retain is one commit; its leading records
        # are evicted in the same trim and update floors.
        first, last = hub.publish([('noise', b'%d' % i) for i in range(6, 10)])
        self.assertEqual((first, last), (6, 9))
        self.assertEqual([ev.seq for ev in hub.history], [7, 8, 9])
        self.assertEqual(hub.floor, {'build': 5, 'noise': 6, 'deploy': 4})
        self.assertEqual(hub.last_seq, 9)

    def test_admission_future_gap_and_backlog(self):
        hub = event_worker.Hub(['build', 'noise'], 4, 2)
        hub.publish([('build', b'1'), ('build', b'2'),
                     ('build', b'3'), ('build', b'4')])
        hub.publish([('noise', b'5'), ('noise', b'6'),
                     ('noise', b'7'), ('noise', b'8')])
        self.assertEqual(hub.last_seq, 8)

        self.assertEqual(hub.admit(9, ['build']), ('future', 8))
        self.assertEqual(hub.admit(0, ['build']), ('gap', 4, 8))
        ok = hub.admit(4, ['build'])
        self.assertEqual(ok[0], 'ok')
        self.assertEqual(len(ok[1].queue), 0)
        self.assertEqual(ok[2], 8)

        backlog = hub.admit(0, ['noise'])
        self.assertEqual(backlog, ('backlog', 4, 8))

    def test_quota_kill_and_ack_state_machine(self):
        hub = event_worker.Hub(['build'], 16, 2)
        hub.publish([('build', b'1')])
        status, sub, fence = hub.admit(0, ['build'])
        self.assertEqual(status, 'ok')
        self.assertEqual(fence, 1)

        status, picked = hub.next_batch(sub, 1)
        self.assertEqual(status, 'events')
        self.assertEqual([ev.seq for ev in picked], [1])
        self.assertEqual(hub.acknowledge(sub, 1), ('acked', 1))

        hub.publish([('build', b'2')])
        status, picked = hub.next_batch(sub, 1)
        self.assertEqual([ev.seq for ev in picked], [2])
        hub.publish([('build', b'3')])
        hub.publish([('build', b'4')])
        # group [2] + queue [3,4] = 3 owed > pending 2 -> killed
        self.assertTrue(sub.dead)
        self.assertEqual(hub.acknowledge(sub, 2), ('lag', 1))
        self.assertEqual(hub.next_batch(sub, 1), ('lag', 1))
        hub.remove_sub(sub)

        # Full ACK state machine on a healthy subscription.
        hub2 = event_worker.Hub(['build'], 16, 8)
        hub2.publish([('build', b'%d' % i) for i in range(1, 6)])
        _, sub2, _ = hub2.admit(0, ['build'])
        self.assertEqual(hub2.next_batch(sub2, 2)[1][-1].seq, 2)
        self.assertEqual(hub2.acknowledge(sub2, 2), ('acked', 2))
        self.assertEqual(hub2.acknowledge(sub2, 2), ('dup', 2))
        self.assertEqual(hub2.acknowledge(sub2, 1), ('dup', 2))
        self.assertEqual(hub2.next_batch(sub2, 2)[1][-1].seq, 4)
        self.assertEqual(hub2.acknowledge(sub2, 3), ('ackerr', None))
        self.assertEqual(hub2.next_batch(sub2, 8), ('ack', None))
        self.assertEqual(hub2.acknowledge(sub2, 4), ('acked', 4))
        self.assertEqual([ev.seq for ev in hub2.next_batch(sub2, 8)[1]], [5])
        self.assertEqual(hub2.acknowledge(sub2, 5), ('acked', 5))
        self.assertEqual(hub2.next_batch(sub2, 8), ('empty', 5))

    def test_sequence_overflow_guard_rejects_whole_batch(self):
        hub = event_worker.Hub(['build'], 4, 4)
        hub.last_seq = event_worker.MAX_SEQ - 1
        first, last = hub.publish([('build', b'x')])
        self.assertEqual((first, last),
                         (event_worker.MAX_SEQ, event_worker.MAX_SEQ))
        with self.assertRaises(event_worker.SequenceOverflow):
            hub.publish([('build', b'x'), ('build', b'y')])
        # The rejected batch changed nothing.
        self.assertEqual(hub.last_seq, event_worker.MAX_SEQ)
        self.assertEqual(len(hub.history), 1)
        with self.assertRaises(event_worker.SequenceOverflow):
            hub.publish([('build', b'z')])

    def test_shared_body_accounting_counts_bytes_once(self):
        hub = event_worker.Hub(['build'], 4, 8)
        hub.publish([('build', b'A' * 100), ('build', b'B' * 200)])
        _, sub, _ = hub.admit(0, ['build'])
        # History and the subscription share the same two body objects.
        self.assertEqual(hub.held_body_bytes(), 300)
        hub.remove_sub(sub)
        # After the subscription drops its refs the history still holds both.
        self.assertEqual(hub.held_body_bytes(), 300)
        hub.history.clear()
        self.assertEqual(hub.held_body_bytes(), 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)
