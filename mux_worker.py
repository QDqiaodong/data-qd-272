"""Multiplex managed client connections over one uplink TCP connection.

Started by ``ManagedListener.replace('mux_worker.py', 'mux', str(port))``
as ``mux_worker.py --managed FD LABEL PORT``.  Local clients keep plain
TCP byte streams; towards the aggregator at ``127.0.0.1:PORT`` every
client is carried as one framed stream on a single shared uplink.

Frame layout on the uplink (all integers in network byte order)::

    1 byte  type
    4 bytes unsigned stream id
    2 bytes unsigned payload length
    ...     payload

    1 OPEN     worker -> aggregator   empty: allocate a stream
    2 OPEN_OK  aggregator -> worker   uint32 initial send credit, 0..4096
    3 DATA     both                   1..1024 bytes of stream data
    4 WINDOW   both                   uint32 added credit for the sender
    5 FIN      both                   empty: this direction is finished
    6 RESET    both                   empty: abort the stream

Per stream and direction, at most 4096 data bytes may be outstanding in
credit and at most 4096 data bytes may sit in user space waiting to be
written.  README.md describes the credit, half-close and failure rules
the aggregator must follow.
"""

import collections
import errno
import selectors
import socket
import struct
import sys

T_OPEN = 1
T_OPEN_OK = 2
T_DATA = 3
T_WINDOW = 4
T_FIN = 5
T_RESET = 6

MAX_DATA = 1024       # payload limit of one DATA frame
MAX_CREDIT = 4096     # per-direction credit and per-stream buffering limit
MAX_SID = 0xFFFFFFFF  # stream ids are uint32, never reused on one uplink

HEADER = struct.Struct('!BIH')
UINT32 = struct.Struct('!I')

CONTROL = object()    # selector tag for the managed control channel
UPLINK = object()     # selector tag for the aggregator connection


class LinkFailure(Exception):
    """The uplink spoke invalid protocol or died: tear the link down."""


class StreamFailure(Exception):
    """One stream violated the protocol: reset only that stream."""


class Stream:
    """One local client connection mapped to one uplink stream id."""

    def __init__(self, cid, conn, sid):
        self.cid = cid
        self.conn = conn
        self.sid = sid
        self.accepted = False       # OPEN_OK received from the aggregator
        self.credit = 0             # remaining local -> uplink DATA credit
        self.out_buf = bytearray()  # client bytes read, not yet framed
        self.in_flight = 0          # client bytes read, not yet on the uplink
        self.forward_eof = False    # client half-closed its write side
        self.forward_fin = False    # FIN queued towards the aggregator
        self.reverse_credit = 0     # credit granted to the aggregator
        self.in_buf = bytearray()   # uplink bytes not yet written to the client
        self.pending_window = 0     # written to the client, not yet returned
        self.reverse_fin = False    # FIN received from the aggregator
        self.reverse_done = False   # local write half shut down
        self.registered = False     # conn is in the selector


class Uplink:
    """The single shared connection to the aggregator."""

    def __init__(self, sock):
        self.sock = sock
        self.connected = False
        self.parse_buf = bytearray()
        self.next_sid = 1     # stream-id space is per uplink connection
        self.max_sid = 0
        # The one frame currently being written: [bytes, offset, DATA sid, DATA
        # payload length].  A partially written frame is never interleaved with
        # another frame; sid/length are None/0 for control frames.
        self.current = None


class Mux:
    """Single-threaded event loop over control channel, uplink and clients."""

    def __init__(self, control, port):
        self.control = control
        self.port = port
        self.selector = selectors.DefaultSelector()
        self.selector.register(control, selectors.EVENT_READ, CONTROL)
        self.ctrl_buf = b''
        self.fd_queue = collections.deque()
        self.uplink = None
        self.streams = {}                  # sid -> Stream, active streams only
        self.waiting = []                  # (cid, conn) waiting for the dial
        self.ctrl_queue = collections.deque()   # whole control frames to send
        self.rr_order = collections.deque()     # sids, DATA round-robin order
        self.pending = 0                   # owned client connections
        self.draining = False
        self.exiting = False

    # ------------------------------------------------------------ main loop

    def run(self):
        while not self.exiting:
            events = self.selector.select()
            for key, mask in events:
                if key.data is CONTROL:
                    self.on_control()
                elif key.data is UPLINK:
                    up = self.uplink
                    if up is None or key.fileobj is not up.sock:
                        continue  # stale event for an already replaced link
                    try:
                        if not up.connected:
                            self.on_dial_complete(up)
                        else:
                            if mask & selectors.EVENT_READ:
                                self.on_uplink_readable(up)
                            if self.uplink is up and mask & selectors.EVENT_WRITE:
                                self.on_uplink_writable(up)
                    except LinkFailure:
                        self.link_failure()
                else:
                    stream = key.data
                    if self.streams.get(stream.sid) is not stream:
                        continue  # stale event for an already closed stream
                    if mask & selectors.EVENT_READ:
                        self.on_client_readable(stream)
                    if (self.streams.get(stream.sid) is stream
                            and mask & selectors.EVENT_WRITE):
                        self.on_client_writable(stream)
            self.housekeeping()
        try:
            self.control.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def housekeeping(self):
        """Queue FIN/WINDOW frames, close finished streams, refresh interests."""
        up = self.uplink
        if up is not None and up.connected:
            for stream in list(self.streams.values()):
                # Reverse FIN: deliver every buffered byte locally first,
                # then close the local write half.
                if (stream.reverse_fin and not stream.reverse_done
                        and not stream.in_buf):
                    try:
                        stream.conn.shutdown(socket.SHUT_WR)
                    except OSError:
                        self.terminate_stream(stream, send_reset=True)
                        continue
                    stream.reverse_done = True
                # Local half-close: FIN only after the last byte was framed.
                if (stream.forward_eof and not stream.forward_fin
                        and not stream.out_buf):
                    stream.forward_fin = True
                    self.ctrl_queue.append(HEADER.pack(T_FIN, stream.sid, 0))
                # Return reverse credit only for bytes actually written to
                # the local socket; this also covers the final bytes after
                # a reverse FIN while the other direction is still open.
                if stream.pending_window:
                    self.ctrl_queue.append(
                        HEADER.pack(T_WINDOW, stream.sid, 4)
                        + UINT32.pack(stream.pending_window))
                    stream.reverse_credit += stream.pending_window
                    stream.pending_window = 0
                if stream.forward_fin and stream.reverse_done:
                    self.terminate_stream(stream, send_reset=False)
        self.update_interests()
        if self.draining and self.pending == 0:
            self.exiting = True

    def update_interests(self):
        up = self.uplink
        if up is not None:
            if up.connected:
                want = selectors.EVENT_READ
                if (up.current is not None or self.ctrl_queue
                        or self.data_ready()):
                    want |= selectors.EVENT_WRITE
            else:
                want = selectors.EVENT_WRITE  # waiting for the connect
            self.selector.modify(up.sock, want, UPLINK)
        for stream in self.streams.values():
            want = 0
            # Reading is paused while 4096 unwritten bytes are pending, so a
            # stalled direction backpressures the producer through TCP.
            if (stream.accepted and not stream.forward_eof
                    and stream.in_flight < MAX_CREDIT):
                want |= selectors.EVENT_READ
            if stream.in_buf and not stream.reverse_done:
                want |= selectors.EVENT_WRITE
            if want:
                if stream.registered:
                    self.selector.modify(stream.conn, want, stream)
                else:
                    self.selector.register(stream.conn, want, stream)
                    stream.registered = True
            elif stream.registered:
                self.selector.unregister(stream.conn)
                stream.registered = False

    def data_ready(self):
        return any(stream.accepted and stream.out_buf and stream.credit
                   for stream in self.streams.values())

    # -------------------------------------------------------- control channel

    def on_control(self):
        try:
            message, fds, _, _ = socket.recv_fds(self.control, 4096, 16)
        except BlockingIOError:
            return
        except OSError:
            self.exiting = True
            return
        if not message and not fds:
            self.exiting = True  # listener is gone
            return
        for fd in fds:
            self.fd_queue.append(socket.socket(fileno=fd))
        self.ctrl_buf += message
        while b'\n' in self.ctrl_buf:
            line, self.ctrl_buf = self.ctrl_buf.split(b'\n', 1)
            parts = line.split()
            if len(parts) == 2 and parts[0] == b'CONN':
                try:
                    cid = int(parts[1])
                except ValueError:
                    continue
                if self.fd_queue:
                    self.accept_client(cid, self.fd_queue.popleft())
                else:
                    # Descriptor missing: release the slot we cannot serve.
                    self.send_line('DONE %d' % cid)
            elif parts == [b'DRAIN']:
                self.draining = True

    def send_line(self, text):
        try:
            self.control.sendall(text.encode('ascii') + b'\n')
        except OSError:
            self.exiting = True

    # ---------------------------------------------------- clients and streams

    def accept_client(self, cid, conn):
        conn.setblocking(False)
        self.pending += 1
        up = self.uplink
        if up is not None and up.connected:
            self.start_stream(cid, conn)
        else:
            self.waiting.append((cid, conn))
            if up is None:
                self.start_dial()

    def start_stream(self, cid, conn):
        up = self.uplink
        if up is None or not up.connected or up.next_sid > MAX_SID:
            # No stream id left on this link: refuse only this fresh client;
            # existing streams keep their ids and may finish.
            try:
                conn.close()
            except OSError:
                pass
            self.send_line('DONE %d' % cid)
            self.pending -= 1
            return
        sid = up.next_sid
        up.next_sid += 1
        up.max_sid = sid
        stream = Stream(cid, conn, sid)
        self.streams[sid] = stream
        self.rr_order.append(sid)
        self.ctrl_queue.append(HEADER.pack(T_OPEN, sid, 0))

    def terminate_stream(self, stream, send_reset):
        """End one stream and release its slot; the other streams continue."""
        if self.streams.get(stream.sid) is not stream:
            return
        del self.streams[stream.sid]
        try:
            self.rr_order.remove(stream.sid)
        except ValueError:
            pass
        if send_reset and self.uplink is not None and self.uplink.connected:
            self.ctrl_queue.append(HEADER.pack(T_RESET, stream.sid, 0))
        # Business data not yet framed is dropped; a partially written frame
        # on the uplink is finished to keep the frame boundary intact.
        stream.out_buf = bytearray()
        stream.in_buf = bytearray()
        if stream.registered:
            try:
                self.selector.unregister(stream.conn)
            except (KeyError, OSError):
                pass
            stream.registered = False
        try:
            stream.conn.close()
        except OSError:
            pass
        self.send_line('DONE %d' % stream.cid)
        self.pending -= 1

    def on_client_readable(self, stream):
        if not stream.accepted or stream.forward_eof:
            return
        room = MAX_CREDIT - stream.in_flight
        if room <= 0:
            return
        try:
            data = stream.conn.recv(room)
        except BlockingIOError:
            return
        except OSError:
            self.terminate_stream(stream, send_reset=True)
            return
        if not data:
            stream.forward_eof = True  # FIN follows once out_buf is framed
            return
        stream.out_buf += data
        stream.in_flight += len(data)

    def on_client_writable(self, stream):
        if not stream.in_buf or stream.reverse_done:
            return
        try:
            sent = stream.conn.send(stream.in_buf)
        except BlockingIOError:
            return
        except OSError:
            self.terminate_stream(stream, send_reset=True)
            return
        del stream.in_buf[:sent]
        # Credit is earned only now, by bytes really written to the socket.
        stream.pending_window += sent

    # ----------------------------------------------------------------- uplink

    def start_dial(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setblocking(False)
        err = sock.connect_ex(('127.0.0.1', self.port))
        if err == 0:
            up = Uplink(sock)
            up.connected = True
            self.uplink = up
            self.selector.register(sock, selectors.EVENT_READ, UPLINK)
            self.promote_waiting()
        elif err in (errno.EINPROGRESS, errno.EWOULDBLOCK, errno.EALREADY):
            up = Uplink(sock)
            self.uplink = up
            self.selector.register(sock, selectors.EVENT_WRITE, UPLINK)
        else:
            sock.close()
            self.fail_waiting()

    def on_dial_complete(self, up):
        try:
            err = up.sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
        except OSError:
            err = errno.EIO
        if err == 0:
            up.connected = True
            self.promote_waiting()
            return
        self.selector.unregister(up.sock)
        try:
            up.sock.close()
        except OSError:
            pass
        if self.uplink is up:
            self.uplink = None
        self.fail_waiting()

    def promote_waiting(self):
        waiting, self.waiting = self.waiting, []
        for cid, conn in waiting:
            self.start_stream(cid, conn)

    def fail_waiting(self):
        """A failed dial closes only the clients that waited for it."""
        waiting, self.waiting = self.waiting, []
        for cid, conn in waiting:
            try:
                conn.close()
            except OSError:
                pass
            self.send_line('DONE %d' % cid)
            self.pending -= 1

    def link_failure(self):
        """Tear down the whole link: close every local stream of it."""
        up = self.uplink
        if up is None:
            return
        self.uplink = None
        try:
            self.selector.unregister(up.sock)
        except (KeyError, OSError):
            pass
        try:
            up.sock.close()
        except OSError:
            pass
        # Nothing of the dead link is replayed on the next one.
        self.ctrl_queue.clear()
        for stream in list(self.streams.values()):
            self.terminate_stream(stream, send_reset=False)

    def on_uplink_readable(self, up):
        try:
            data = up.sock.recv(65536)
        except BlockingIOError:
            return
        except OSError:
            raise LinkFailure()
        if not data:
            raise LinkFailure()  # closed, possibly in the middle of a frame
        up.parse_buf += data
        while True:
            if len(up.parse_buf) < 7:
                return
            ftype, sid, length = HEADER.unpack(up.parse_buf[:7])
            if ftype == T_OPEN or ftype > T_RESET:
                raise LinkFailure()  # OPEN from the aggregator / unknown type
            if ftype in (T_OPEN_OK, T_WINDOW):
                if length != 4:
                    raise LinkFailure()
            elif ftype == T_DATA:
                if not 1 <= length <= MAX_DATA:
                    raise LinkFailure()
            elif length != 0:
                raise LinkFailure()  # FIN and RESET carry no payload
            if len(up.parse_buf) < 7 + length:
                return  # half a frame: wait, deliver nothing yet
            payload = bytes(up.parse_buf[7:7 + length])
            del up.parse_buf[:7 + length]
            if sid < 1 or sid > up.max_sid:
                raise LinkFailure()  # stream id never assigned on this link
            stream = self.streams.get(sid)
            if stream is None:
                continue  # late well-formed frame for a closed stream
            try:
                self.dispatch_frame(stream, ftype, payload)
            except StreamFailure:
                self.terminate_stream(stream, send_reset=True)

    def dispatch_frame(self, stream, ftype, payload):
        if ftype == T_OPEN_OK:
            if stream.accepted:
                raise StreamFailure()  # duplicate OPEN_OK
            credit = UINT32.unpack(payload)[0]
            if credit > MAX_CREDIT:
                raise StreamFailure()
            stream.accepted = True
            stream.credit = credit
            # Grant the reverse 4096 first thing after being accepted.
            stream.reverse_credit = MAX_CREDIT
            self.ctrl_queue.append(
                HEADER.pack(T_WINDOW, stream.sid, 4) + UINT32.pack(MAX_CREDIT))
            return
        if ftype == T_RESET:
            self.terminate_stream(stream, send_reset=False)
            return
        if not stream.accepted:
            raise StreamFailure()  # DATA/WINDOW/FIN before OPEN_OK
        if ftype == T_DATA:
            if stream.reverse_fin:
                raise StreamFailure()  # data after the reverse FIN
            size = len(payload)
            if size > stream.reverse_credit:
                raise StreamFailure()  # DATA beyond the granted credit
            stream.reverse_credit -= size
            stream.in_buf += payload
        elif ftype == T_WINDOW:
            value = UINT32.unpack(payload)[0]
            if not 1 <= value <= MAX_CREDIT:
                raise StreamFailure()
            if stream.credit + value > MAX_CREDIT:
                raise StreamFailure()  # credit would exceed 4096
            stream.credit += value
        elif ftype == T_FIN:
            if stream.reverse_fin:
                raise StreamFailure()  # duplicate FIN
            stream.reverse_fin = True

    def on_uplink_writable(self, up):
        while True:
            if up.current is None:
                frame = self.next_frame()
                if frame is None:
                    return
                up.current = frame
            data, offset, sid, data_len = up.current
            try:
                sent = up.sock.send(data[offset:])
            except BlockingIOError:
                return
            except OSError:
                raise LinkFailure()
            if sent == 0:
                return
            offset += sent
            if offset == len(data):
                if sid is not None:
                    stream = self.streams.get(sid)
                    if stream is not None:
                        stream.in_flight -= data_len
                up.current = None
            else:
                up.current[1] = offset

    def next_frame(self):
        # Control frames first; DATA frames round-robin across streams so one
        # stream without credit or with a stalled socket never stops the rest.
        if self.ctrl_queue:
            return [self.ctrl_queue.popleft(), 0, None, 0]
        for _ in range(len(self.rr_order)):
            sid = self.rr_order[0]
            self.rr_order.rotate(-1)
            stream = self.streams.get(sid)
            if stream is None or not stream.accepted:
                continue
            if not stream.out_buf or not stream.credit:
                continue
            size = min(len(stream.out_buf), stream.credit, MAX_DATA)
            payload = bytes(stream.out_buf[:size])
            del stream.out_buf[:size]
            stream.credit -= size
            return [HEADER.pack(T_DATA, sid, size) + payload, 0, sid, size]
        return None


def main(argv):
    if len(argv) < 5 or argv[1] != '--managed':
        sys.stderr.write('usage: mux_worker.py --managed FD LABEL PORT\n')
        return 2
    try:
        control = socket.socket(fileno=int(argv[2]))
    except (ValueError, OSError) as exc:
        sys.stderr.write('invalid managed control descriptor: %s\n' % exc)
        return 2
    port_text = argv[4]
    if (not port_text.isascii() or not port_text.isdigit()
            or not 1 <= int(port_text) <= 65535):
        try:
            control.sendall(b'INIT-ERR invalid aggregator port\n')
        except OSError:
            pass
        return 1
    mux = Mux(control, int(port_text))
    mux.send_line('READY')
    if mux.exiting:
        return 1
    mux.run()
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
