"""Cross-rotation deployment event worker.

Started by a ``ManagedListener`` as::

    event_worker.py --managed FD LABEL TOPICS RETAIN PENDING

``TOPICS`` is a comma separated table of 1..8 distinct topic names
(1..24 ASCII letters, digits, ``_`` or ``-``), e.g.
``build,deploy,noise``.  ``RETAIN`` (1..256) is the total number of
events kept in the public history across all topics; ``PENDING``
(1..64) caps the number of matching events owed (not yet delivered and
not yet acknowledged) to one subscription.  Invalid configuration makes
``initialize`` raise and the managed startup fails through the existing
``INIT-ERR`` path.

Protocol (all headers are LF-terminated ASCII lines of at most 128
bytes including the LF; integers are unsigned decimal):

* A connection's first successful ``PUB`` or ``SUB`` fixes its role.
  Publishers send only ``PUB`` afterwards; subscribers only ``NEXT``
  and ``ACK``.
* ``PUB <count>\\n`` followed by ``count`` times
  ``ITEM <topic> <length>\\n`` and exactly ``length`` raw body bytes.
  A batch has 1..8 items, bodies are 1..16384 bytes.  A complete valid
  batch commits atomically with contiguous sequence numbers starting at
  1; the reply is ``OK <first> <last>\\n``.  Unknown topics answer
  ``ERR topic\\n``; malformed requests, wrong roles, overlong headers
  and truncated batches (EOF while a batch is still arriving) answer
  ``ERR syntax\\n``; both classes close the connection.  A commit that
  would pass sequence ``2^63-1`` rejects the whole batch with
  ``ERR sequence\\n``.
* ``SUB <after> <topic>[,<topic>...]\\n`` admits a subscription.  The
  admission boundary ``fence`` is the last committed sequence; the
  initial backlog is the matching public-history events with
  ``after < seq <= fence``.  Answers are ``CURSOR <after> <fence>\\n``
  or one of ``ERR future <fence>\\n``, ``ERR gap <floor> <fence>\\n``
  (``after`` is below the highest sequence already evicted for the
  selected topics) and ``ERR backlog <count> <fence>\\n`` (the initial
  backlog exceeds ``PENDING``); every admission error closes the
  connection.
* ``NEXT <limit>\\n`` (limit 1..8) returns the next up to ``limit``
  ordered deliverable records as ``EVENTS <count>\\n`` followed by
  ``EVENT <seq> <topic> <length>\\n`` and the raw bytes, or
  ``EMPTY <tail>\\n`` where ``tail`` is the global commit boundary used
  for the decision.  Every non-empty reply must be closed by
  ``ACK <last_seq>\\n`` before another ``NEXT``; a valid ACK answers
  ``ACKED <seq>\\n`` and releases that group.  Duplicate ACKs at or
  below the current ack position answer ``ACKED <position>``; ACKing a
  non-last record of the open group, or calling ``NEXT`` while a group
  is unacked, answers ``ERR ack\\n`` and keeps the state.
* A commit that pushes a live subscription's total owed matching events
  over ``PENDING`` permanently kills that subscription and releases its
  backlog; its next legal ``NEXT``/``ACK`` gets ``ERR lag
  <last_ack>\\n`` and the connection closes.  Responses already being
  written are allowed to finish.

Sequence numbers, history and subscriptions live only in this worker
process and disappear when it exits; old positions can only renew a
subscription inside the same generation.

Memory: every committed event owns one bytes object that is shared by
the public history and every subscription still holding it.  History is
trimmed to ``RETAIN`` events at each commit and each live subscription
holds at most ``PENDING`` owed events, so retained business bodies stay
bounded (well under the 16 MiB worker budget at the maximum
configuration).  All socket waits are bounded so an idle or slow
connection never blocks the other clients (connections are served on
their own threads by ``worker.run_managed``).
"""

import collections
import socket
import string
import threading

from worker import run_managed

MAX_TOPICS = 8
MAX_TOPIC_LEN = 24
MIN_RETAIN = 1
MAX_RETAIN = 256
MIN_PENDING = 1
MAX_PENDING = 64
MAX_HEADER = 128              # header line length including the LF
MAX_BATCH = 8
MIN_BODY = 1
MAX_BODY = 16384
MAX_SEQ = (1 << 63) - 1
IO_TIMEOUT = 30.0             # bounded wait per recv/send call, seconds

TOPIC_CHARS = frozenset(string.ascii_letters + string.digits + '_-')


class SequenceOverflow(Exception):
    """A commit would assign a sequence above ``2^63-1``."""


class ProtocolError(Exception):
    """The peer violated the line/batch protocol; ``kind`` is the ERR name."""

    def __init__(self, kind='syntax'):
        self.kind = kind
        super().__init__(kind)


class CleanEOF(Exception):
    """The peer closed the write side between complete commands."""


class Event:
    """One committed event; ``data`` is the single shared body copy."""

    __slots__ = ('seq', 'topic', 'data')

    def __init__(self, seq, topic, data):
        self.seq = seq
        self.topic = topic
        self.data = data


class Subscription:
    """Per-connection subscription state.

    ``queue`` holds matching events not yet put into a NEXT response;
    ``group`` is the list of records of the latest non-empty NEXT
    response, awaiting its ACK (``None`` when no group is open).  Both
    together are the owed delivery/acknowledgement set counted against
    ``pending``.
    """

    __slots__ = ('topics', 'topic_set', 'after', 'last_ack', 'queue',
                 'group', 'dead', 'lag_ack')

    def __init__(self, topics, after):
        self.topics = tuple(topics)
        self.topic_set = frozenset(topics)
        self.after = after
        self.last_ack = after          # last confirmed position (initial after)
        self.queue = collections.deque()
        self.group = None              # list[Event] or None
        self.dead = False
        self.lag_ack = after          # last_ack frozen when killed

    def owed(self):
        return len(self.queue) + (len(self.group) if self.group else 0)

    def kill(self):
        """Permanently invalidate this subscription and drop its refs."""
        if self.dead:
            return
        self.dead = True
        self.lag_ack = self.last_ack
        self.queue.clear()
        self.group = None


class Hub:
    """The process-wide event store and subscription registry."""

    def __init__(self, topics, retain, pending):
        self.topic_list = tuple(topics)
        self.topics = frozenset(topics)
        self.retain = retain
        self.pending = pending
        self.lock = threading.Lock()
        self.last_seq = 0
        self.history = collections.deque()   # Event in commit order
        self.floor = {topic: 0 for topic in topics}  # max evicted seq/topic
        self.subs = set()

    # ------------------------------------------------------------- commits

    def publish(self, items):
        """Commit a fully read, validated batch atomically.

        ``items`` is a list of ``(topic, body bytes)`` in batch order.
        Returns ``(first_seq, last_seq)``.  Raises ``SequenceOverflow``
        when the batch would cross ``MAX_SEQ``; in that case nothing is
        assigned or changed.
        """
        with self.lock:
            count = len(items)
            if self.last_seq + count > MAX_SEQ:
                raise SequenceOverflow()
            first = self.last_seq + 1
            events = [Event(first + index, topic, data)
                      for index, (topic, data) in enumerate(items)]
            self.last_seq = events[-1].seq
            self.history.extend(events)

            # Public history keeps only the newest ``retain`` events,
            # regardless of topic.  A batch larger than retain is one
            # commit: even its leading records can be evicted here and
            # their topic floors updated in the same trim.
            while len(self.history) > self.retain:
                evicted = self.history.popleft()
                if evicted.seq > self.floor[evicted.topic]:
                    self.floor[evicted.topic] = evicted.seq

            # Fan the committed events out to every live subscription.
            # A commit that pushes the owed matching set over pending
            # kills exactly that subscription; the commit itself and
            # all other subscriptions proceed.
            for sub in list(self.subs):
                if sub.dead:
                    continue
                for ev in events:
                    if ev.topic in sub.topic_set:
                        sub.queue.append(ev)
                if sub.owed() > self.pending:
                    sub.kill()
            return first, self.last_seq

    # ---------------------------------------------------------- admission

    def admit(self, after, topics):
        """Validate and create a subscription.

        Returns a status tuple:
        ``('ok', sub, fence)``,
        ``('future', fence)``,
        ``('gap', floor, fence)`` or
        ``('backlog', count, fence)``.
        """
        with self.lock:
            fence = self.last_seq
            if after > fence:
                return ('future', fence)
            floor = max(self.floor[topic] for topic in topics)
            if after < floor:
                return ('gap', floor, fence)
            topic_set = frozenset(topics)
            selected = [ev for ev in self.history
                        if ev.topic in topic_set and ev.seq > after]
            if len(selected) > self.pending:
                return ('backlog', len(selected), fence)
            sub = Subscription(topics, after)
            sub.queue.extend(selected)   # shares the Event/body objects
            self.subs.add(sub)
            return ('ok', sub, fence)

    def remove_sub(self, sub):
        with self.lock:
            self.subs.discard(sub)
            sub.queue.clear()
            sub.group = None

    # ------------------------------------------------------------- delivery

    def next_batch(self, sub, limit):
        """Decide one NEXT against a fixed commit boundary."""
        with self.lock:
            if sub.dead:
                return ('lag', sub.lag_ack)
            if sub.group is not None:
                return ('ack', None)
            fence = self.last_seq
            picked = []
            while sub.queue and len(picked) < limit:
                picked.append(sub.queue.popleft())
            if not picked:
                return ('empty', fence)
            # The group is fixed here; the response is written without
            # the lock and later commits may rotate history underneath.
            sub.group = picked
            return ('events', picked)

    def acknowledge(self, sub, seq):
        """Apply an ACK.  See module docstring for the state rules."""
        with self.lock:
            if sub.dead:
                return ('lag', sub.lag_ack)
            if sub.group is not None:
                last_seq = sub.group[-1].seq
                if seq == last_seq:
                    sub.last_ack = seq
                    sub.group = None
                    return ('acked', seq)
                if seq <= sub.last_ack:
                    return ('dup', sub.last_ack)
                return ('ackerr', None)
            if seq <= sub.last_ack:
                return ('dup', sub.last_ack)
            return ('ackerr', None)

    # ------------------------------------------------------------ resources

    def held_body_bytes(self):
        """Distinct business body bytes currently reachable in the worker.

        Shared Event bodies are counted once via object identity.  This
        is a diagnostics/accounting helper, not part of the protocol.
        """
        with self.lock:
            seen = set()
            total = 0

            def count_event(ev):
                nonlocal total
                marker = id(ev.data)
                if marker not in seen:
                    seen.add(marker)
                    total += len(ev.data)

            for ev in self.history:
                count_event(ev)
            for sub in self.subs:
                for ev in sub.queue:
                    count_event(ev)
                if sub.group:
                    for ev in sub.group:
                        count_event(ev)
            return total


# ----------------------------------------------------------------- parsing


def parse_decimal(token):
    """Parse an unsigned decimal ASCII token; reject signs and separators."""
    if not token or not all(0x30 <= byte <= 0x39 for byte in token):
        raise ProtocolError('syntax')
    return int(token)


def valid_topic_name(name):
    return (isinstance(name, str) and 1 <= len(name) <= MAX_TOPIC_LEN
            and all(char in TOPIC_CHARS for char in name))


def parse_topics(text):
    topics = text.split(',')
    if not 1 <= len(topics) <= MAX_TOPICS:
        raise ValueError('topic table must contain 1..8 topics')
    normalized = []
    seen = set()
    for name in topics:
        if not valid_topic_name(name):
            raise ValueError('invalid topic name %r' % name)
        if name in seen:
            raise ValueError('duplicate topic %r' % name)
        seen.add(name)
        normalized.append(name)
    return normalized


def parse_bounded_decimal(text, low, high, label):
    if not isinstance(text, str) or not text.isascii() or not text.isdigit():
        raise ValueError('%s must be a decimal integer' % label)
    value = int(text)
    if not low <= value <= high:
        raise ValueError('%s must be between %d and %d' % (label, low, high))
    return value


# --------------------------------------------------------------------- I/O


class Reader:
    """Per-connection framed reader with a small leftover buffer.

    Headers are read line by line with the 128-byte limit; fixed-length
    bodies are read exactly and any bytes already buffered are consumed
    first so TCP segmentation and pipelining are handled.
    """

    def __init__(self, sock):
        self.sock = sock
        self.buf = bytearray()

    def read_header(self):
        """Return one header line including its LF.

        Raises ``CleanEOF`` when the peer ends the stream with no
        pending byte, and ``ProtocolError('syntax')`` for an overlong
        line, a bounded wait timeout or an I/O failure.
        """
        while True:
            newline = self.buf.find(b'\n')
            if newline != -1:
                line = bytes(self.buf[:newline + 1])
                del self.buf[:newline + 1]
                if len(line) > MAX_HEADER:
                    raise ProtocolError('syntax')
                return line
            if len(self.buf) >= MAX_HEADER:
                # Even a following LF would make the line exceed 128.
                raise ProtocolError('syntax')
            try:
                chunk = self.sock.recv(4096)
            except (socket.timeout, TimeoutError, OSError):
                raise ProtocolError('syntax') from None
            if not chunk:
                if self.buf:
                    raise ProtocolError('syntax')
                raise CleanEOF()
            self.buf.extend(chunk)

    def read_body(self, size):
        """Read exactly ``size`` raw body bytes or raise ProtocolError."""
        out = bytearray()
        remaining = size
        while remaining > 0:
            if self.buf:
                take = min(remaining, len(self.buf))
                out.extend(self.buf[:take])
                del self.buf[:take]
                remaining -= take
                continue
            try:
                chunk = self.sock.recv(min(remaining, 65536))
            except (socket.timeout, TimeoutError, OSError):
                raise ProtocolError('syntax') from None
            if not chunk:
                raise ProtocolError('syntax')   # truncated batch body
            out.extend(chunk)
            remaining -= len(chunk)
        return bytes(out)


class Session:
    """One client connection's command loop."""

    def __init__(self, hub, conn):
        self.hub = hub
        self.conn = conn
        self.reader = Reader(conn)
        self.role = None          # 'pub' or 'sub' once a command succeeds
        self.sub = None

    # ------------------------------------------------------------- output

    def send(self, data):
        self.conn.sendall(data)

    def send_error(self, kind):
        self.send(b'ERR ' + kind.encode('ascii') + b'\n')

    # --------------------------------------------------------------- loop

    def run(self):
        try:
            self.conn.settimeout(IO_TIMEOUT)
            try:
                self.conn.setsockopt(socket.IPPROTO_TCP,
                                     socket.TCP_NODELAY, 1)
            except OSError:
                pass
            while True:
                try:
                    line = self.reader.read_header()
                except CleanEOF:
                    return  # normal EOF between complete commands
                except ProtocolError as exc:
                    try:
                        self.send_error(exc.kind)
                    except OSError:
                        pass
                    return
                if not self.dispatch(line):
                    return
        except OSError:
            return
        finally:
            if self.sub is not None:
                self.hub.remove_sub(self.sub)
            try:
                self.conn.close()
            except OSError:
                pass

    def dispatch(self, line):
        words = line[:-1].split()
        if not words:
            self.send_error('syntax')
            return False
        verb = words[0]
        if self.role is None:
            if verb == b'PUB':
                self.role = 'pub'
                return self.do_pub(words)
            if verb == b'SUB':
                self.role = 'sub'
                return self.do_sub(words)
            self.send_error('syntax')
            return False
        if self.role == 'pub':
            if verb != b'PUB':
                self.send_error('syntax')      # wrong role
                return False
            return self.do_pub(words)
        # subscriber role: only NEXT and ACK
        if verb == b'NEXT':
            return self.do_next(words)
        if verb == b'ACK':
            return self.do_ack(words)
        self.send_error('syntax')              # wrong role / bad command
        return False

    # ------------------------------------------------------------- PUB

    def do_pub(self, words):
        try:
            if len(words) != 2:
                raise ProtocolError('syntax')
            count = parse_decimal(words[1])
            if not 1 <= count <= MAX_BATCH:
                raise ProtocolError('syntax')
            items = []
            for _ in range(count):
                item_line = self.reader.read_header()
                iw = item_line[:-1].split()
                if len(iw) != 3 or iw[0] != b'ITEM':
                    raise ProtocolError('syntax')
                try:
                    topic = iw[1].decode('ascii')
                except UnicodeDecodeError:
                    raise ProtocolError('syntax') from None
                length = parse_decimal(iw[2])
                if not MIN_BODY <= length <= MAX_BODY:
                    raise ProtocolError('syntax')
                if topic not in self.hub.topics:
                    # The body is deliberately not consumed: we close now.
                    self.send_error('topic')
                    return False
                data = self.reader.read_body(length)
                items.append((topic, data))
            try:
                first, last = self.hub.publish(items)
            except SequenceOverflow:
                self.send_error('sequence')
                return False
            self.send(b'OK %d %d\n' % (first, last))
            return True
        except CleanEOF:
            # EOF while assembling this batch: a truncated batch.
            try:
                self.send_error('syntax')
            except OSError:
                pass
            return False
        except ProtocolError as exc:
            try:
                self.send_error(exc.kind)
            except OSError:
                pass
            return False

    # ------------------------------------------------------------- SUB

    def do_sub(self, words):
        try:
            if len(words) != 3:
                raise ProtocolError('syntax')
            after = parse_decimal(words[1])
            topic_tokens = words[2].split(b',')
            if not 1 <= len(topic_tokens) <= MAX_TOPICS:
                raise ProtocolError('syntax')
            topics = []
            seen = set()
            for token in topic_tokens:
                try:
                    name = token.decode('ascii')
                except UnicodeDecodeError:
                    raise ProtocolError('syntax') from None
                if not valid_topic_name(name) or name in seen:
                    raise ProtocolError('syntax')
                seen.add(name)
                if name not in self.hub.topics:
                    self.send_error('topic')
                    return False
                topics.append(name)
            result = self.hub.admit(after, topics)
        except ProtocolError as exc:
            self.send_error(exc.kind)
            return False
        status = result[0]
        if status == 'future':
            self.send(b'ERR future %d\n' % result[1])
            return False
        if status == 'gap':
            self.send(b'ERR gap %d %d\n' % (result[1], result[2]))
            return False
        if status == 'backlog':
            self.send(b'ERR backlog %d %d\n' % (result[1], result[2]))
            return False
        sub, fence = result[1], result[2]
        self.sub = sub
        self.send(b'CURSOR %d %d\n' % (after, fence))
        return True

    # ------------------------------------------------------------ NEXT

    def do_next(self, words):
        if len(words) != 2:
            self.send_error('syntax')
            return False
        try:
            limit = parse_decimal(words[1])
        except ProtocolError:
            self.send_error('syntax')
            return False
        if not 1 <= limit <= MAX_BATCH:
            self.send_error('syntax')
            return False
        status, payload = self.hub.next_batch(self.sub, limit)
        if status == 'lag':
            self.send(b'ERR lag %d\n' % payload)
            return False
        if status == 'ack':
            self.send(b'ERR ack\n')
            return True                       # state unchanged, keep serving
        if status == 'empty':
            self.send(b'EMPTY %d\n' % payload)
            return True
        picked = payload
        # Each EVENT header is immediately followed by its own body,
        # matching the request-side ITEM framing; do not coalesce all
        # record headers ahead of the bodies.
        self.send(b'EVENTS %d\n' % len(picked))
        for ev in picked:
            self.send(b'EVENT %d %s %d\n'
                      % (ev.seq, ev.topic.encode('ascii'), len(ev.data)))
            self.conn.sendall(ev.data)
        return True

    # ------------------------------------------------------------- ACK

    def do_ack(self, words):
        if len(words) != 2:
            self.send_error('syntax')
            return False
        try:
            seq = parse_decimal(words[1])
        except ProtocolError:
            self.send_error('syntax')
            return False
        status, value = self.hub.acknowledge(self.sub, seq)
        if status == 'lag':
            self.send(b'ERR lag %d\n' % value)
            return False
        if status in ('acked', 'dup'):
            self.send(b'ACKED %d\n' % value)
            return True
        self.send(b'ERR ack\n')
        return True                           # state unchanged


# ------------------------------------------------------------------ startup


def initialize(label, *args):
    if len(args) != 3:
        raise ValueError('expected TOPICS RETAIN PENDING')
    topics_text, retain_text, pending_text = args
    topics = parse_topics(topics_text)
    retain = parse_bounded_decimal(retain_text, MIN_RETAIN, MAX_RETAIN,
                                   'retain')
    pending = parse_bounded_decimal(pending_text, MIN_PENDING, MAX_PENDING,
                                    'pending')
    return Hub(topics, retain, pending)


def handle(hub, connection):
    Session(hub, connection).run()


if __name__ == '__main__':
    run_managed(initialize, handle)
