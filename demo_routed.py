"""Routing demo: one address, reservation-aware seats, a live handover.

Two loopback backends play the bulk and build downstreams.  The demo walks
the acceptance sequence and prints real bytes, process ownership, waiting
order and seat counts.
"""

import socket
import threading
import time

from activation import RoutedListener


class Backend:
    """Accept downstream connections, record bytes, optionally answer."""

    def __init__(self, reply=None, close_after_reply=False):
        self.reply = reply
        self.close_after_reply = close_after_reply
        self.server = socket.socket()
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(('127.0.0.1', 0))
        self.server.listen(8)
        self.server.settimeout(0.2)
        self.port = self.server.getsockname()[1]
        self.records = []
        self.conns = []
        self.lock = threading.Lock()
        self._stop = False
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        while not self._stop:
            try:
                conn, _ = self.server.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self.lock:
                self.conns.append(conn)
            threading.Thread(target=self._serve, args=(conn,),
                             daemon=True).start()
        try:
            self.server.close()
        except OSError:
            pass

    def _serve(self, conn):
        data = bytearray()
        while True:
            chunk = conn.recv(65536)
            if not chunk:
                break
            data += chunk
        with self.lock:
            self.records.append(bytes(data))
        if self.reply is not None:
            conn.sendall(self.reply(bytes(data)))
        if self.close_after_reply:
            conn.close()

    def wait(self, payload, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.lock:
                if payload in self.records:
                    return True
            time.sleep(0.01)
        return False

    def close_listener(self):
        """Stop accepting but keep the already accepted connections."""
        self._stop = True
        time.sleep(0.3)

    def close(self):
        self._stop = True
        time.sleep(0.2)
        with self.lock:
            conns = list(self.conns)
        for conn in conns:
            try:
                conn.close()
            except OSError:
                pass


def wait_for(predicate, timeout=5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


def recv_all(conn, timeout=5):
    conn.settimeout(timeout)
    data = bytearray()
    while True:
        chunk = conn.recv(4096)
        if not chunk:
            return bytes(data)
        data += chunk


if __name__ == '__main__':
    bulk = Backend()
    fallback = Backend(reply=lambda data: b'fb:' + data, close_after_reply=True)
    build = Backend(reply=lambda data: b'build:' + data, close_after_reply=True)
    routes = {
        'bulk': {'prefix': b'GET /b', 'primary': bulk.port,
                 'fallback': fallback.port, 'reserved': 0},
        'build': {'prefix': b'GET /build', 'primary': build.port,
                  'reserved': 1},
    }
    with RoutedListener(routes, 2) as listener:
        v1 = listener.replace_router('v1')
        address = listener.address
        print('listening on %s:%d, routing worker pid %d'
              % (address[0], address[1], v1.pid))

        a = socket.create_connection(address)
        a.sendall(b'GET /bulk:A')
        a.shutdown(socket.SHUT_WR)
        bulk.wait(b'GET /bulk:A')
        print('A  bulk primary received %r' % bulk.records[-1])
        print('   snapshot %s' % listener.route_snapshot())

        b = socket.create_connection(address)
        b.sendall(b'GET /b')
        wait_for(lambda: (v1.pid, 6) in listener.route_snapshot()['classifying'])
        print('B  six bytes inspected by pid %d, still classifying' % v1.pid)

        v2 = listener.replace_router('v2')
        print('handover: active %d, draining %d'
              % (listener.snapshot()['active'],
                 listener.snapshot()['draining']))
        b.sendall(b'ulk:B')
        b.shutdown(socket.SHUT_WR)
        c = socket.create_connection(address)
        c.sendall(b'GET /bulk:C')
        c.shutdown(socket.SHUT_WR)
        wait_for(lambda: len(listener.route_snapshot()['waiting']) == 2)
        print('   waiting order %s'
              % (listener.route_snapshot()['waiting'],))

        d = socket.create_connection(address)
        d.sendall(b'GET /build:D')
        d.shutdown(socket.SHUT_WR)
        print('D  build reserved seat -> %r' % recv_all(d))
        wait_for(lambda: listener.route_snapshot()['in_use']['build'] == 0)
        print('   snapshot %s' % listener.route_snapshot())
        print('   bulk primary conns %d, fallback conns %d'
              % (len(bulk.conns), len(fallback.conns)))

        # Only now is A answered and finished, freeing the shared seat.
        bulk.close_listener()
        with bulk.lock:
            live = list(bulk.conns)
        live[0].sendall(b'A-answer')
        live[0].shutdown(socket.SHUT_WR)
        print('A  old generation answer %r' % recv_all(a))

        print('B  answer %r' % recv_all(b))
        print('C  answer %r' % recv_all(c))
        print('   fallback received %r' % (fallback.records,))
        wait_for(lambda: v1.poll() is not None)
        print('old generation exited: %s' % (v1.poll() is not None))
        print('address unchanged: %s' % (listener.address == address))
    for backend in (bulk, fallback, build):
        backend.close()
