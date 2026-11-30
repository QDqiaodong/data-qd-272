"""Mux worker demo: two plain-TCP clients share one framed uplink.

Starts a ManagedListener with mux_worker.py and a loopback aggregator
that prints every frame it sees, grants credit and echoes data back.
"""

import socket
import struct
import threading
from pathlib import Path

from activation import ManagedListener

MUX = Path(__file__).with_name('mux_worker.py')
HEADER = struct.Struct('!BIH')
TYPES = {1: 'OPEN', 2: 'OPEN_OK', 3: 'DATA', 4: 'WINDOW', 5: 'FIN', 6: 'RESET'}


def describe(payload):
    if len(payload) == 4:
        return 'value=%d' % struct.unpack('!I', payload)[0]
    return 'payload=%r' % (payload,)


class EchoAggregator:
    """Accepts the one uplink, answers OPEN with credit, echoes DATA."""

    def __init__(self):
        self.server = socket.socket()
        self.server.bind(('127.0.0.1', 0))
        self.server.listen(1)
        self.port = self.server.getsockname()[1]
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        conn, _ = self.server.accept()
        print('aggregator: uplink accepted on 127.0.0.1:%d' % self.port)
        buf = bytearray()
        while True:
            data = conn.recv(4096)
            if not data:
                print('aggregator: uplink closed')
                return
            buf += data
            while len(buf) >= 7:
                ftype, sid, length = HEADER.unpack(buf[:7])
                if len(buf) < 7 + length:
                    break
                payload = bytes(buf[7:7 + length])
                del buf[:7 + length]
                print('aggregator: recv %-7s sid=%d %s'
                      % (TYPES[ftype], sid, describe(payload)))
                if ftype == 1:      # OPEN -> OPEN_OK with full credit
                    self._send(conn, 2, sid, struct.pack('!I', 4096))
                elif ftype == 3:    # DATA -> echo it back
                    self._send(conn, 3, sid, payload)
                elif ftype == 5:    # FIN -> finish the reverse direction
                    self._send(conn, 5, sid)

    @staticmethod
    def _send(conn, ftype, sid, payload=b''):
        print('aggregator: send %-7s sid=%d %s'
              % (TYPES[ftype], sid, describe(payload)))
        conn.sendall(HEADER.pack(ftype, sid, len(payload)) + payload)


if __name__ == '__main__':
    aggregator = EchoAggregator()
    with ManagedListener(connection_limit=4) as listener:
        worker = listener.replace(MUX, 'mux', str(aggregator.port))
        print('mux worker pid %d; clients connect to %s:%d'
              % ((worker.pid,) + listener.address))
        clients = []
        for name, message in (('anna', b'hello from anna'),
                              ('bob', b'hello from bob')):
            client = socket.create_connection(listener.address)
            client.sendall(message)
            client.shutdown(socket.SHUT_WR)  # half-close after the request
            clients.append((name, client, message))
        for name, client, message in clients:
            reply = read = bytearray()
            while True:
                chunk = client.recv(4096)
                if not chunk:
                    break
                read += chunk
            print('client %-4s sent %r, got echo %r, then EOF'
                  % (name, message, bytes(read)))
            client.close()
    print('worker reaped: %s' % (worker.poll() is not None))
