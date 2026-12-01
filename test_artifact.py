"""Acceptance tests for artifact_worker.py.

Real managed worker processes, real loopback mirrors and real client
sockets.  Mirrors record every request they receive and can hold a reply
at a chosen block until the test releases it, so ordering and "no
backfill" claims are checked from observed bytes and request counts
rather than sleeps.
"""

import hashlib
import json
import os
import select
import socket
import tempfile
import threading
import time
import unittest

from activation import ManagedListener, TransitionError

ARTIFACT = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                        'artifact_worker.py')
BLOCK = 4096


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def make_blocks(count, last=BLOCK, tag=b'block'):
    """Deterministic, distinct block contents; the final one may be short."""
    blocks = []
    for index in range(count):
        size = BLOCK if index < count - 1 else last
        seed = hashlib.sha256(b'%s/%d' % (tag, index)).digest()
        blocks.append((seed * (size // len(seed) + 1))[:size])
    return blocks


def spec_of(blocks):
    whole = b''.join(blocks)
    return {'length': len(whole), 'sha256': sha256(whole),
            'blocks': [sha256(block) for block in blocks]}


def read_exactly(conn, size, timeout=5):
    conn.settimeout(timeout)
    data = bytearray()
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise AssertionError('EOF after %d of %d bytes' % (len(data), size))
        data += chunk
    return bytes(data)


def read_until_eof(conn, timeout=5):
    conn.settimeout(timeout)
    data = bytearray()
    while True:
        chunk = conn.recv(65536)
        if not chunk:
            return bytes(data)
        data += chunk


class Mirror:
    """A loopback mirror that records requests and can stall or corrupt replies."""

    def __init__(self, contents, port=0):
        self.contents = {name: bytes(data) for name, data in contents.items()}
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(('127.0.0.1', port))
        self.server.listen(16)
        self.server.settimeout(0.2)
        self.port = self.server.getsockname()[1]
        self.lock = threading.Lock()
        self.requests = []            # (artifact name, tuple of indices)
        self.bad_blocks = set()       # (name, index) served with wrong bytes
        self.omit_blocks = set()      # (name, index) never served
        self.missing_names = set()    # names answered with MISS
        self._hold = None             # (name, index, 'before'|'after')
        self.held = threading.Event()
        self.proceed = threading.Event()
        self._conns = []
        self._closed = False
        threading.Thread(target=self._accept_loop, daemon=True).start()

    # ------------------------------------------------------------- controls

    def corrupt(self, name, *indices):
        self.bad_blocks.update((name, index) for index in indices)

    def repair(self, name, *indices):
        self.bad_blocks.difference_update((name, index) for index in indices)

    def omit(self, name, *indices):
        self.omit_blocks.update((name, index) for index in indices)

    def mark_missing(self, name):
        self.missing_names.add(name)

    def arm_hold(self, name, index, when):
        """Pause the next reply touching (name, index) before/after that block."""
        self._hold = (name, index, when)
        self.held.clear()
        self.proceed.clear()

    def wait_held(self, timeout=5):
        if not self.held.wait(timeout):
            raise AssertionError('mirror %d never reached the hold point'
                                 % self.port)

    def release(self):
        self.proceed.set()

    def request_count(self):
        with self.lock:
            return len(self.requests)

    def requests_since(self, marker):
        with self.lock:
            return list(self.requests[marker:])

    def close(self):
        self._closed = True
        if self._hold is not None:
            self.proceed.set()
        try:
            self.server.close()
        except OSError:
            pass
        with self.lock:
            conns = list(self._conns)
        for conn in conns:
            try:
                conn.close()
            except OSError:
                pass

    # -------------------------------------------------------------- serving

    def _accept_loop(self):
        while not self._closed:
            try:
                conn, _ = self.server.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self.lock:
                self._conns.append(conn)
            threading.Thread(target=self._service, args=(conn,),
                             daemon=True).start()

    def _service(self, conn):
        try:
            conn.settimeout(10)
            line = b''
            while not line.endswith(b'\n'):
                chunk = conn.recv(1024)
                if not chunk:
                    return
                line += chunk
                if len(line) > 1024:
                    return
            words = line.strip().split(b' ')
            if len(words) != 3 or words[0] != b'BLOCKS':
                return
            name = words[1].decode('ascii', 'replace')
            try:
                indices = [int(part) for part in words[2].split(b',')]
            except ValueError:
                return
            with self.lock:
                self.requests.append((name, tuple(indices)))
            if name in self.missing_names or name not in self.contents:
                conn.sendall(b'MISS\n')
                return
            whole = self.contents[name]
            for index in indices:
                if (name, index) in self.omit_blocks:
                    continue
                if self._at_hold(name, index, 'before'):
                    self._pause()
                offset = index * BLOCK
                data = whole[offset:offset + BLOCK]
                if (name, index) in self.bad_blocks and data:
                    data = bytes([data[0] ^ 0xFF]) + data[1:]
                conn.sendall(b'DATA %d %d\n' % (index, len(data)) + data)
                if self._at_hold(name, index, 'after'):
                    self._pause()
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass
            with self.lock:
                if conn in self._conns:
                    self._conns.remove(conn)

    def _at_hold(self, name, index, when):
        return self._hold == (name, index, when)

    def _pause(self):
        self.held.set()
        self.proceed.wait(10)


class ArtifactCase(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.listener = ManagedListener(connection_limit=8)
        self.addCleanup(self.listener.close)
        self.clients = []

    def mirror(self, contents, port=0):
        mirror = Mirror(contents, port=port)
        self.addCleanup(mirror.close)
        return mirror

    def unavailable_port(self):
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        probe.bind(('127.0.0.1', 0))
        self.addCleanup(probe.close)
        return probe.getsockname()[1]

    def manifest_path(self, artifacts):
        path = os.path.join(self.temp.name, 'manifest.json')
        with open(path, 'w', encoding='utf-8') as handle:
            json.dump(artifacts, handle)
        return path

    def start(self, artifacts, primary_port, backup_port, cache_blocks,
              raw=None):
        path = os.path.join(self.temp.name, 'manifest.json')
        with open(path, 'w', encoding='utf-8') as handle:
            if raw is None:
                json.dump(artifacts, handle)
            else:
                handle.write(raw)
        return self.listener.replace(ARTIFACT, 'artifact', path,
                                     str(primary_port), str(backup_port),
                                     str(cache_blocks))

    def client(self):
        conn = socket.create_connection(self.listener.address, timeout=5)
        self.clients.append(conn)
        return conn

    def request(self, text):
        """Send one request line and collect the complete reply."""
        conn = self.client()
        conn.sendall(text.encode('ascii') + b'\n')
        return read_until_eof(conn)

    def offline(self, name, ranges):
        return self.request('READ OFFLINE %s %s' % (name, ranges))

    def online(self, name, ranges):
        return self.request('READ ONLINE %s %s' % (name, ranges))

    def warm(self, name, indices):
        return self.request('WARM %s %s' % (name, indices))

    def tearDown(self):
        for conn in self.clients:
            try:
                conn.close()
            except OSError:
                pass


class OfflineIsolationTest(ArtifactCase):
    """A paused warm publishes nothing; offline reads never touch mirrors."""

    def test_warm_pause_blocks_its_whole_group_without_partial_publish(self):
        blocks = make_blocks(5)
        spec = spec_of(blocks)
        backup_port = self.unavailable_port()
        primary = self.mirror({'pack': b''.join(blocks)})
        self.start({'pack': spec}, primary.port, backup_port, 8)

        self.assertEqual(self.warm('pack', '0'), b'OK\n')
        self.assertEqual(primary.requests_since(0), [('pack', (0,))])

        # Block 1 is delivered correctly, then the mirror pauses; block 2
        # will come back corrupted once the hold is released.
        primary.corrupt('pack', 2)
        primary.arm_hold('pack', 1, 'after')
        box = {}

        def run_warm():
            box['reply'] = self.warm('pack', '1,2')

        thread = threading.Thread(target=run_warm, daemon=True)
        thread.start()
        primary.wait_held()

        marker = primary.request_count()   # the in-flight warm request
        self.assertEqual(self.offline('pack', '0:4096'),
                         b'OK 4096\n' + blocks[0])
        self.assertEqual(self.offline('pack', '4096:4096'), b'ERR offline\n')
        self.assertEqual(primary.request_count(), marker,
                         'offline reads contacted the mirror')

        primary.release()
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(box['reply'], b'ERR unavailable\n')
        # The whole group failed atomically: block 1 is not published either.
        self.assertEqual(self.offline('pack', '4096:4096'), b'ERR offline\n')

        # A good and a bad range in one online read: the mirror is held after
        # delivering block 1, and nothing may reach the client before the
        # whole read is verified.
        primary.arm_hold('pack', 1, 'after')
        conn = self.client()
        conn.sendall(b'READ ONLINE pack 4096:4096,8192:4096\n')
        primary.wait_held()
        readable, _, _ = select.select([conn], [], [], 0.3)
        self.assertEqual(readable, [],
                         'a partial reply was sent before the error')
        primary.release()
        self.assertEqual(read_until_eof(conn), b'ERR unavailable\n')

        # The primary recovers only for block 1; one online read succeeds
        # without publishing anything.
        primary.repair('pack', 1)
        primary.repair('pack', 2)
        self.assertEqual(self.online('pack', '4096:4096'),
                         b'OK 4096\n' + blocks[1])
        self.assertEqual(self.offline('pack', '4096:4096'), b'ERR offline\n')
        self.assertEqual(self.offline('pack', '8192:4096'), b'ERR offline\n')


class BackupFillTest(ArtifactCase):
    """A bad primary block falls through to the backup, then stays cached."""

    def test_backup_fills_the_missing_block_and_offline_needs_no_mirror(self):
        blocks = make_blocks(5)
        spec = spec_of(blocks)
        contents = {'pack': b''.join(blocks)}
        primary = self.mirror(contents)
        backup = self.mirror(contents)
        primary.corrupt('pack', 2)
        self.start({'pack': spec}, primary.port, backup.port, 8)

        self.assertEqual(self.warm('pack', '0'), b'OK\n')
        primary_mark = primary.request_count()
        backup_mark = backup.request_count()
        self.assertEqual(self.warm('pack', '1,2'), b'OK\n')
        self.assertEqual(primary.requests_since(primary_mark),
                         [('pack', (1, 2))])
        self.assertEqual(backup.requests_since(backup_mark),
                         [('pack', (2,))])
        # Only the still missing block went to the backup, in one request.

        # Block 2 first and repeated, then a range spanning blocks 0 and 1.
        reply = self.offline('pack', '8192:16,0:4097,8192:16')
        first = blocks[2][:16]
        middle = blocks[0] + blocks[1][:1]
        expected = b'OK 4129\n' + first + middle + first
        self.assertEqual(reply, expected)
        primary_mark = primary.request_count()
        backup_mark = backup.request_count()

        # The same group warmed again is already published: no mirror request.
        self.assertEqual(self.warm('pack', '1,2'), b'OK\n')
        self.assertEqual(primary.requests_since(primary_mark), [])
        self.assertEqual(backup.requests_since(backup_mark), [])

        # With both mirrors gone the offline reply is byte-for-byte identical.
        primary.close()
        backup.close()
        self.assertEqual(self.offline('pack', '8192:16,0:4097,8192:16'),
                         expected)
        self.assertEqual(self.warm('pack', '1,2'), b'OK\n')


class CapacityTest(ArtifactCase):
    """Quota is decided against the set published at release time."""

    def test_parallel_warm_results_follow_the_final_remaining_quota(self):
        blocks = make_blocks(6, last=100)
        spec = spec_of(blocks)
        contents = {'pack': b''.join(blocks)}
        primary = self.mirror(contents)
        backup = self.mirror(contents)
        self.start({'pack': spec}, primary.port, backup.port, 4)  # cache=4

        self.assertEqual(self.warm('pack', '0,1,2'), b'OK\n')
        self.assertEqual(primary.requests_since(0), [('pack', (0, 1, 2))])

        # Warm block 3 and hold the mirror before it answers.
        primary.arm_hold('pack', 3, 'before')
        box = {}

        def run_warm():
            box['reply'] = self.warm('pack', '3')

        thread = threading.Thread(target=run_warm, daemon=True)
        thread.start()
        primary.wait_held()
        self.assertEqual(primary.requests_since(1), [('pack', (3,))])
        self.assertEqual(self.offline('pack', '12288:100'), b'ERR offline\n')

        # While 3 is still waiting, block 4 fills the fourth and last slot.
        self.assertEqual(self.warm('pack', '4'), b'OK\n')
        self.assertEqual(primary.requests_since(2), [('pack', (4,))])

        # Releasing 3 lets its verified digits arrive, but the quota is gone.
        primary.release()
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(box['reply'], b'ERR capacity\n')
        self.assertEqual(self.offline('pack', '12288:100'), b'ERR offline\n')
        self.assertEqual(self.offline('pack', '16384:100'),
                         b'OK 100\n' + blocks[4][:100])
        self.assertEqual(self.offline('pack', '0:4097'),
                         b'OK 4097\n' + blocks[0] + blocks[1][:1])


class LargeArtifactTest(ArtifactCase):
    """A 4 MiB artifact is read block-wise, never held whole in user space."""

    @staticmethod
    def _vm_hwm_kb(pid):
        with open('/proc/%d/status' % pid) as handle:
            for line in handle:
                if line.startswith('VmHWM:'):
                    return int(line.split()[1])
        raise AssertionError('no VmHWM for pid %d' % pid)

    def test_first_and_last_block_without_whole_file_buffering(self):
        blocks = make_blocks(1024)            # exactly 4 MiB
        spec = spec_of(blocks)
        whole = b''.join(blocks)
        contents = {'big': whole}
        primary = self.mirror(contents)
        backup = self.mirror(contents)
        primary.corrupt('big', 1023)
        worker = self.start({'big': spec}, primary.port, backup.port, 8)

        baseline = self._vm_hwm_kb(worker.pid)
        reply = self.online('big', '0:16,4194296:8')
        self.assertEqual(reply, b'OK 24\n' + whole[0:16] + whole[4194296:])
        self.assertEqual(primary.requests_since(0), [('big', (0, 1023))])
        self.assertEqual(backup.requests_since(0), [('big', (1023,))])
        # Let the worker settle (threads, reaped mirror sockets).
        time.sleep(0.2)

        growth = self._vm_hwm_kb(worker.pid) - baseline
        self.assertLess(growth, 2048,
                        'worker peak memory grew by %d KiB for one small read'
                        % growth)
        # The online fill was temporary: nothing became offline-readable.
        self.assertEqual(self.offline('big', '0:16'), b'ERR offline\n')
        self.assertEqual(self.offline('big', '4194296:8'), b'ERR offline\n')


class StartupValidationTest(ArtifactCase):
    def test_invalid_configuration_or_manifest_fails_startup(self):
        blocks = make_blocks(2)

        def good_spec():
            return {'pack': spec_of(blocks)}

        bad_manifests = {
            'not json': 'this is not json',
            'not object': '[]',
            'empty': '{}',
            'name with space': json.dumps({'bad name': spec_of(blocks)}),
            'uppercase digest': json.dumps(
                {'pack': {'length': 8192, 'sha256': 'A' * 64,
                          'blocks': [sha256(blocks[0]), sha256(blocks[1])]}}),
            'bad block digest': json.dumps(
                {'pack': {'length': 8192, 'sha256': sha256(b''.join(blocks)),
                          'blocks': ['zz' + '0' * 62, sha256(blocks[1])]}}),
            'wrong block count': json.dumps(
                {'pack': {'length': 8192, 'sha256': sha256(b''.join(blocks)),
                          'blocks': [sha256(blocks[0])]}}),
            'zero length': json.dumps(
                {'pack': {'length': 0, 'sha256': sha256(b''.join(blocks)),
                          'blocks': [sha256(blocks[0]), sha256(blocks[1])]}}),
            'boolean length': json.dumps(
                {'pack': {'length': True,
                          'sha256': sha256(b''.join(blocks)),
                          'blocks': [sha256(blocks[0]), sha256(blocks[1])]}}),
            'too long': json.dumps(
                {'pack': {'length': 4194305,
                          'sha256': sha256(b''.join(blocks)),
                          'blocks': [sha256(blocks[0]), sha256(blocks[1])]}}),
        }
        cases = []
        path = os.path.join(self.temp.name, 'missing.json')
        cases.append((path, '9001', '9002', '4'))
        for index, raw in enumerate(bad_manifests.values()):
            path = os.path.join(self.temp.name, 'bad-%d.json' % index)
            with open(path, 'w', encoding='utf-8') as handle:
                handle.write(raw)
            cases.append((path, '9001', '9002', '4'))
        # More than 1 MiB is rejected before JSON parsing.
        path = os.path.join(self.temp.name, 'huge.json')
        with open(path, 'w', encoding='utf-8') as handle:
            handle.write('{' + ' ' * (1024 * 1024) + '}')
        cases.append((path, '9001', '9002', '4'))
        good = self.manifest_path(good_spec())
        cases.extend([
            (good, '0', '9002', '4'),
            (good, '65536', '9002', '4'),
            (good, 'abc', '9002', '4'),
            (good, '9001', '9001', '4'),
            (good, '9001', '9002', '0'),
            (good, '9001', '9002', '129'),
            (good, '9001', '9002', 'x'),
        ])
        for manifest, primary, backup, cache in cases:
            with self.assertRaises(TransitionError) as caught:
                self.listener.replace(ARTIFACT, 'artifact', manifest,
                                      primary, backup, cache)
            self.assertEqual(caught.exception.reason, 'startup-failed')
            self.assertEqual(self.listener.snapshot(), {
                'active': None, 'starting': None, 'draining': None,
                'in_use': 0})
        # Too few arguments fail the same way.
        with self.assertRaises(TransitionError) as caught:
            self.listener.replace(ARTIFACT, 'artifact', good, '9001')
        self.assertEqual(caught.exception.reason, 'startup-failed')


class ProtocolTest(ArtifactCase):
    def setUp(self):
        super().setUp()
        self.blocks = make_blocks(16, last=7)   # 15 full blocks + 7 bytes
        self.spec = spec_of(self.blocks)
        self.contents = {'pack': b''.join(self.blocks)}
        self.primary = self.mirror(self.contents)
        self.backup = self.mirror(self.contents)
        self.start({'pack': self.spec}, self.primary.port,
                   self.backup.port, 4)

    def test_request_errors_use_the_documented_codes(self):
        cases = [
            ('', b'ERR syntax\n'),
            ('WARM', b'ERR syntax\n'),
            ('WARM pack', b'ERR syntax\n'),
            ('WARM pack 0,', b'ERR syntax\n'),
            ('WARM pack 0,0', b'ERR syntax\n'),
            ('WARM pack -1', b'ERR syntax\n'),
            ('WARM pack 0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16',
             b'ERR syntax\n'),
            ('READ OFFLINE pack 0', b'ERR syntax\n'),
            ('READ SIDEWAYS pack 0:1', b'ERR syntax\n'),
            ('READ OFFLINE pack 0:1:2', b'ERR syntax\n'),
            ('READ ONLINE pack 0:x', b'ERR syntax\n'),
            ('WARM ghost 0', b'ERR artifact\n'),
            ('READ OFFLINE ghost 0:1', b'ERR artifact\n'),
            ('WARM pack 16', b'ERR range\n'),
            ('READ OFFLINE pack 65536:1', b'ERR range\n'),
            ('READ OFFLINE pack 0:0', b'ERR range\n'),
            ('READ OFFLINE pack 0:65537', b'ERR range\n'),
            ('READ OFFLINE pack 0:65536,0:65536', b'ERR range\n'),
            # 16 ranges spanning 17 distinct blocks exceed the block limit.
            ('READ OFFLINE pack 4095:4098,8192:1,12288:1,16384:1,20480:1,'
             '24576:1,28672:1,32768:1,36864:1,40960:1,45056:1,49152:1,'
             '53248:1,57344:1,61440:1,65536:1', b'ERR range\n'),
        ]
        for text, expected in cases:
            self.assertEqual(self.request(text), expected)
        # An unterminated request is a syntax error, not a hang.
        conn = self.client()
        conn.sendall(b'READ OFFLINE pack 0:1')
        conn.shutdown(socket.SHUT_WR)
        self.assertEqual(read_until_eof(conn), b'ERR syntax\n')
        # Requests of 512 bytes without LF, or longer, are rejected.
        conn = self.client()
        conn.sendall(b'a' * 512)
        self.assertEqual(read_until_eof(conn), b'ERR syntax\n')
        conn = self.client()
        conn.sendall(b'a' * 510 + b'\n')   # 511 bytes: framing accepted
        self.assertEqual(read_until_eof(conn), b'ERR syntax\n')
        self.assertEqual(self.primary.requests_since(0), [])
        self.assertEqual(self.backup.requests_since(0), [])

    def test_short_final_block_occupies_one_cache_slot(self):
        self.assertEqual(self.warm('pack', '0,1'), b'OK\n')
        marker = (self.primary.request_count(), self.backup.request_count())
        self.assertEqual(self.warm('pack', '0,1'), b'OK\n')  # already published
        self.assertEqual((self.primary.request_count(),
                          self.backup.request_count()), marker)
        # Three published plus the seven-byte final block fills the cache.
        short_index = len(self.blocks) - 1
        self.assertEqual(self.warm('pack', '2,%d' % short_index), b'OK\n')
        self.assertEqual(self.offline('pack', '61440:7'),
                         b'OK 7\n' + self.blocks[-1])
        # One more block cannot fit, even though it is only 7 bytes long.
        self.assertEqual(self.warm('pack', '3'), b'ERR capacity\n')
        self.assertEqual(self.offline('pack', '0:4096'),
                         b'OK 4096\n' + self.blocks[0])

    def test_online_miss_and_missing_mirror(self):
        self.assertEqual(self.online('pack', '0:4096'),
                         b'OK 4096\n' + self.blocks[0])
        self.assertEqual(self.offline('pack', '0:4096'), b'ERR offline\n')

        self.primary.mark_missing('pack')
        self.backup.mark_missing('pack')
        marker = (self.primary.request_count(), self.backup.request_count())
        self.assertEqual(self.online('pack', '4096:64'), b'ERR unavailable\n')
        self.assertEqual(self.primary.request_count(), marker[0] + 1)
        self.assertEqual(self.backup.request_count(), marker[1] + 1)
        self.assertEqual(self.warm('pack', '2'), b'ERR unavailable\n')
        self.assertEqual(self.offline('pack', '8192:64'), b'ERR offline\n')


if __name__ == '__main__':
    unittest.main()
