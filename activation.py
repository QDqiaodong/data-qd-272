"""Keep a listening socket available across separate worker processes."""

import collections
import errno
import itertools
import json
import os
import select
import socket
import string
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path


class Listener:
    def __init__(self, backlog=8):
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        with ExitStack() as cleanup:
            cleanup.callback(self._socket.close)
            self._socket.bind(('127.0.0.1', 0))
            self._socket.listen(backlog)
            self.address = self._socket.getsockname()
            cleanup.pop_all()
        self._worker = None

    def start(self, worker, *args):
        if self._socket.fileno() < 0:
            raise RuntimeError('listener is closed')
        if self._worker is not None and self._worker.poll() is None:
            raise RuntimeError('a worker is already running')
        fd = self._socket.fileno()
        self._worker = subprocess.Popen([sys.executable, str(Path(worker)), str(fd), *args], pass_fds=(fd,))
        return self._worker

    def close(self):
        try:
            if self._worker is not None and self._worker.poll() is None:
                self._worker.terminate()
                try:
                    self._worker.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self._worker.kill()
                    self._worker.wait()
        finally:
            self._socket.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class TransitionError(Exception):
    """A managed replacement could not be carried out.

    ``reason`` is ``startup-failed`` when the candidate's startup or
    takeover confirmation is known to have failed, ``startup-timeout``
    when it did not confirm in time, and ``busy`` when no worker slot or
    replacement slot is free (no extra process is started then).
    """

    def __init__(self, reason, detail=''):
        self.reason = reason
        super().__init__(detail or reason)


def _bounded_int(name, value, low, high):
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError('%s must be an int, got %s' % (name, type(value).__name__))
    if not low <= value <= high:
        raise ValueError('%s must be between %d and %d, got %r' % (name, low, high, value))
    return value


class _ManagedWorker:
    """Bookkeeping for one managed worker process."""

    def __init__(self, popen, control, label):
        self.popen = popen
        self.control = control
        self.label = label
        # starting -> active -> draining; 'doomed' once replace() gave up on
        # it, 'gone' once the monitor thread reaped it.
        self.state = 'starting'
        self.conns = set()          # connection ids currently owned
        self.ready = False          # sent READY
        self.failed = False         # sent INIT-ERR or died before READY
        self.init_error = None
        self.reaped = threading.Event()
        self.monitor = None


class ManagedListener:
    """Listening socket handed from one managed worker generation to the next.

    The listener itself stays the only acceptor on the address.  Accepted
    connections are passed over a control channel to the active worker
    generation, so at most ``connection_limit`` accepted-but-open
    connections exist at any time and further clients wait in the kernel
    listen queue.  A replaced worker keeps its accepted connections until
    they finish, then exits on its own.
    """

    def __init__(self, backlog=8, connection_limit=2):
        _bounded_int('backlog', backlog, 1, 32)
        _bounded_int('connection_limit', connection_limit, 1, 8)
        self._limit = connection_limit
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        with ExitStack() as cleanup:
            cleanup.callback(self._socket.close)
            self._socket.bind(('127.0.0.1', 0))
            self._socket.listen(backlog)
            self.address = self._socket.getsockname()
            cleanup.pop_all()
        self._socket.setblocking(False)
        self._cond = threading.Condition()
        self._closed = False
        self._workers = []
        self._pending = collections.deque()  # accepted, not yet handed over
        self._in_use = 0
        self._conn_ids = itertools.count(1)
        self._wake_r, self._wake_w = socket.socketpair()
        self._wake_r.setblocking(False)
        self._wake_w.setblocking(False)
        self._acceptor = threading.Thread(
            target=self._accept_loop, name='managed-listener-accept', daemon=True)
        self._acceptor.start()

    # ------------------------------------------------------------------ API

    def replace(self, worker_path, label, *args, timeout=3):
        """Start the next worker generation and return its ``subprocess.Popen``.

        Returns only after the candidate initialized and actually owns new
        connections.  Raises ``TransitionError`` otherwise.
        """
        with self._cond:
            if self._closed:
                raise RuntimeError('listener is closed')
        self._check_replace_args(label, args, timeout)
        with self._cond:
            if self._closed:
                raise RuntimeError('listener is closed')
            if any(worker.state == 'starting' for worker in self._workers):
                raise TransitionError('busy', 'a replacement is already in progress')
            if len(self._workers) >= 2:
                raise TransitionError('busy', 'no free managed worker slot')
            parent_end, child_end = socket.socketpair()
            try:
                popen = subprocess.Popen(
                    [sys.executable, str(Path(worker_path)), '--managed',
                     str(child_end.fileno()), label, *args],
                    pass_fds=(child_end.fileno(),))
            except Exception:
                parent_end.close()
                child_end.close()
                raise
            child_end.close()
            worker = _ManagedWorker(popen, parent_end, label)
            self._workers.append(worker)
            worker.monitor = threading.Thread(
                target=self._monitor_worker, args=(worker,),
                name='managed-worker-monitor', daemon=True)
            worker.monitor.start()
        self._await_takeover(worker, timeout)
        return worker.popen

    def snapshot(self):
        """Current generation pids and total occupied connection slots."""
        with self._cond:
            result = {'active': None, 'starting': None, 'draining': None,
                      'in_use': self._in_use}
            for worker in self._workers:
                if worker.state in ('active', 'starting', 'draining'):
                    result[worker.state] = worker.popen.pid
            return result

    def close(self):
        with self._cond:
            if self._closed:
                return
            self._closed = True
            workers = list(self._workers)
            pending = list(self._pending)
            self._pending.clear()
        self._wake_acceptor()
        self._acceptor.join(timeout=5)
        self._socket.close()
        for _, conn in pending:
            conn.close()
        for worker in workers:
            if worker.popen.poll() is None:
                try:
                    worker.popen.terminate()
                except OSError:
                    pass
        for worker in workers:
            try:
                worker.popen.wait(timeout=3)
            except subprocess.TimeoutExpired:
                worker.popen.kill()
                worker.popen.wait()
        for worker in workers:
            try:
                worker.control.close()
            except OSError:
                pass
        for worker in workers:
            if worker.monitor is not None:
                worker.monitor.join(timeout=3)
        self._wake_r.close()
        self._wake_w.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    # ------------------------------------------------------------- validation

    @staticmethod
    def _check_replace_args(label, args, timeout):
        if not isinstance(label, str):
            raise TypeError('label must be a str, got %s' % type(label).__name__)
        try:
            encoded = label.encode('ascii')
        except UnicodeEncodeError:
            raise ValueError('label must be ASCII') from None
        if not 1 <= len(encoded) <= 32:
            raise ValueError('label must be 1..32 ASCII bytes, got %d' % len(encoded))
        if len(args) > 8:
            raise ValueError('at most 8 extra arguments, got %d' % len(args))
        for arg in args:
            if not isinstance(arg, str):
                raise TypeError('extra arguments must be str, got %s' % type(arg).__name__)
            if len(arg.encode('utf-8')) > 256:
                raise ValueError('extra arguments must be at most 256 bytes')
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise TypeError('timeout must be a number, got %s' % type(timeout).__name__)
        if not 0 < timeout <= 10:
            raise ValueError('timeout must be positive and at most 10 seconds')

    # -------------------------------------------------------------- takeover

    def _await_takeover(self, worker, timeout):
        deadline = time.monotonic() + timeout
        with self._cond:
            if not self._wait_ready_locked(worker, deadline):
                failure = self._takeover_failure_locked(worker, timeout)
                worker.state = 'doomed'
            else:
                self._promote_locked(worker)
                self._cond.notify_all()
                failure = None
        if failure is None:
            self._wake_acceptor()
            return
        self._retire(worker)
        raise failure

    def _wait_ready_locked(self, worker, deadline):
        """Wait until the candidate is READY, failed or the deadline hits."""
        while (worker.state == 'starting' and not worker.ready
               and not worker.failed and not self._closed):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            self._cond.wait(remaining)
        return (worker.state == 'starting' and worker.ready
                and not worker.failed and not self._closed)

    def _takeover_failure_locked(self, worker, timeout):
        if worker.failed or worker.state != 'starting':
            return TransitionError('startup-failed', self._failure_detail(worker))
        if self._closed:
            return RuntimeError('listener is closed')
        return TransitionError(
            'startup-timeout',
            'worker %r did not take over within %.3f seconds'
            % (worker.label, timeout))

    def _promote_locked(self, worker):
        old = self._active_locked()
        if old is not None:
            old.state = 'draining'
            try:
                old.control.sendall(b'DRAIN\n')
            except OSError:
                pass
        worker.state = 'active'
        while self._pending:
            cid, conn = self._pending[0]
            if not self._hand_over(cid, worker, conn):
                break
            self._pending.popleft()
            worker.conns.add(cid)
            self._queued_delivered(cid, worker, conn)

    def _queued_delivered(self, cid, worker, conn):
        """Hook: a queued connection was handed to *worker*; close it now."""
        conn.close()

    def _failure_detail(self, worker):
        parts = ['managed worker %r failed to start' % worker.label]
        if worker.init_error:
            parts.append('initialize() raised: %s' % worker.init_error)
        code = worker.popen.poll()
        if code is not None:
            parts.append('exit status %r' % (code,))
        return '; '.join(parts)

    def _retire(self, worker):
        """Terminate a rejected candidate and wait until it is reaped."""
        popen = worker.popen
        if popen.poll() is None:
            try:
                popen.terminate()
            except OSError:
                pass
        if not worker.reaped.wait(2.0):
            try:
                popen.kill()
            except OSError:
                pass
            worker.reaped.wait(5.0)

    def _active_locked(self):
        for worker in self._workers:
            if worker.state == 'active':
                return worker
        return None

    # --------------------------------------------------------------- monitor

    def _monitor_worker(self, worker):
        try:
            self._read_worker_messages(worker)
        except OSError:
            pass
        # The control channel is gone.  A drained worker shuts it down just
        # before exiting, so allow a grace period before cleaning up a
        # worker that closed the channel but refuses to leave.
        self._monitor_finished(worker)
        popen = worker.popen
        try:
            popen.wait(timeout=2)
        except subprocess.TimeoutExpired:
            try:
                popen.terminate()
            except OSError:
                pass
            try:
                popen.wait(timeout=2)
            except subprocess.TimeoutExpired:
                popen.kill()
                popen.wait()
        with self._cond:
            if worker in self._workers:
                self._workers.remove(worker)
            self._in_use -= len(worker.conns)
            worker.conns.clear()
            if worker.state == 'starting' and not worker.ready:
                worker.failed = True
            worker.state = 'gone'
            self._cond.notify_all()
        worker.reaped.set()
        self._worker_gone(worker)
        self._wake_acceptor()
        try:
            worker.control.close()
        except OSError:
            pass

    def _monitor_finished(self, worker):
        """Hook: the control channel of *worker* closed (before reaping)."""

    def _read_worker_messages(self, worker):
        control = worker.control
        buffered = b''
        while True:
            data = control.recv(4096)
            if not data:
                return
            buffered += data
            while b'\n' in buffered:
                line, buffered = buffered.split(b'\n', 1)
                self._worker_message(worker, line)

    def _worker_gone(self, worker):
        """Hook: *worker* was removed; its connection slots were freed."""

    def _worker_message(self, worker, line):
        parts = line.decode('ascii', 'replace').split(' ', 1)
        if parts[0] == 'READY':
            with self._cond:
                if worker.state == 'starting':
                    worker.ready = True
                self._cond.notify_all()
        elif parts[0] == 'INIT-ERR':
            with self._cond:
                worker.init_error = parts[1] if len(parts) > 1 else ''
                if worker.state == 'starting':
                    worker.failed = True
                self._cond.notify_all()
        elif parts[0] == 'DONE' and len(parts) == 2:
            try:
                cid = int(parts[1])
            except ValueError:
                return
            with self._cond:
                if cid in worker.conns:
                    worker.conns.discard(cid)
                    self._in_use -= 1
                self._cond.notify_all()
            self._wake_acceptor()
        self._worker_line(worker, line)

    def _worker_line(self, worker, line):
        """Hook: every complete control line, after base bookkeeping."""

    # -------------------------------------------------------------- acceptor

    def _accept_loop(self):
        while True:
            with self._cond:
                if self._closed:
                    return
                can_accept = (self._active_locked() is not None
                              and self._in_use < self._limit)
            if not can_accept:
                self._wait_for_wakeup()
                continue
            try:
                readable, _, _ = select.select([self._socket, self._wake_r], [], [])
            except (OSError, ValueError):
                return
            if self._wake_r in readable:
                self._drain_wakeup()
                continue
            try:
                conn, _ = self._socket.accept()
            except BlockingIOError:
                continue
            except OSError as exc:
                if exc.errno == errno.ECONNABORTED:
                    continue
                return
            self._dispatch(conn)

    def _dispatch(self, conn):
        with self._cond:
            if self._closed:
                conn.close()
                return
            cid = next(self._conn_ids)
            self._in_use += 1
            target = self._active_locked()
            try:
                if self._dispatch_accepted(cid, conn, target):
                    # The hook owns the connection and its slot accounting.
                    return
            except Exception:
                self._in_use -= 1
                conn.close()
                raise
            if target is not None:
                handed = self._hand_over(cid, target, conn)
                if handed:
                    target.conns.add(cid)
                    conn.close()
            else:
                # No usable active generation right now: keep the connection
                # (it already counts against the limit) for the next one.
                self._pending.append((cid, conn))

    def _hand_over(self, cid, target, conn):
        try:
            socket.send_fds(target.control, [b'CONN %d\n' % cid],
                            [conn.fileno()])
        except OSError:
            return False
        return True

    def _dispatch_accepted(self, cid, conn, target):
        """Hook: a client was accepted and counts against the limit.

        Must keep ``conn`` open (its descriptors stay valid); return true
        when the hook handled the connection itself.
        """
        return False

    def _wake_acceptor(self):
        try:
            self._wake_w.send(b'\0')
        except (BlockingIOError, OSError):
            pass

    def _wait_for_wakeup(self):
        try:
            select.select([self._wake_r], [], [])
        except (OSError, ValueError):
            pass
        self._drain_wakeup()

    def _drain_wakeup(self):
        try:
            while self._wake_r.recv(64):
                pass
        except (BlockingIOError, OSError):
            pass





# ---------------------------------------------------------------- routing

_ROUTE_NAME_CHARS = frozenset(string.ascii_letters + string.digits + '_-')


def validate_routes(routes, route_limit):
    """Check and normalize a routing table; invalid input raises.

    Returns the table with ``label`` added to each route -- the route name
    the worker reports in ``WAIT``/``GRANT`` lines.  No listener is opened
    when the configuration is rejected.
    """
    route_limit = _bounded_int('route_limit', route_limit, 1, 8)
    if not isinstance(routes, dict):
        raise TypeError('routes must be a dict, got %s' % type(routes).__name__)
    if not 1 <= len(routes) <= 8:
        raise ValueError('routes must contain 1..8 entries, got %d' % len(routes))
    normalized = {}
    prefixes = set()
    reserved_total = 0
    for name, spec in routes.items():
        if not isinstance(name, str):
            raise TypeError('route names must be str, got %s' % type(name).__name__)
        try:
            encoded = name.encode('ascii')
        except UnicodeEncodeError:
            raise ValueError('route name %r must be ASCII' % name) from None
        if not 1 <= len(encoded) <= 32:
            raise ValueError('route name %r must be 1..32 ASCII bytes' % name)
        if not set(name) <= _ROUTE_NAME_CHARS:
            raise ValueError('route name %r may only use letters, digits, _ and -'
                             % name)
        if not isinstance(spec, dict):
            raise TypeError('route %r must be a dict, got %s'
                            % (name, type(spec).__name__))
        missing = [key for key in ('prefix', 'primary', 'reserved')
                   if key not in spec]
        if missing:
            raise ValueError('route %r is missing %s' % (name, ', '.join(missing)))
        prefix = spec['prefix']
        if not isinstance(prefix, bytes):
            raise TypeError('route %r prefix must be bytes, got %s'
                            % (name, type(prefix).__name__))
        if not 1 <= len(prefix) <= 32:
            raise ValueError('route %r prefix must be 1..32 bytes' % name)
        if prefix in prefixes:
            raise ValueError('route %r prefix %r is not unique' % (name, prefix))
        prefixes.add(prefix)
        primary = _bounded_int('route %r primary' % name, spec['primary'], 1, 65535)
        fallback = spec.get('fallback')
        if fallback is not None:
            fallback = _bounded_int('route %r fallback' % name, fallback, 1, 65535)
            if fallback == primary:
                raise ValueError('route %r fallback must differ from primary' % name)
        reserved = _bounded_int('route %r reserved' % name, spec['reserved'],
                                0, route_limit)
        reserved_total += reserved
        normalized[name] = {'label': name, 'prefix': bytes(prefix),
                            'primary': primary, 'fallback': fallback,
                            'reserved': reserved}
    if reserved_total > route_limit:
        raise ValueError('reserved seats total %d exceed route_limit %d'
                         % (reserved_total, route_limit))
    return normalized










class _RouteWait:
    """One connection waiting for a downstream seat of its route."""

    __slots__ = ('cid', 'worker', 'route')

    def __init__(self, cid, worker, route):
        self.cid = cid
        self.worker = worker
        self.route = route


class RoutedListener(ManagedListener):
    """A shared client entry that routes each connection to one downstream.

    Every accepted client is handed to the routing worker, which reads the
    first bytes and reports ``WAIT`` once the route is decided.  The
    listener owns the downstream seat bookkeeping for the whole lifetime of
    the instance (two generations share it) and answers ``GRANT`` when the
    route may dial.  The worker keeps the client connection for its whole
    lifetime; all events -- and the final ``END`` that frees the seat and
    the connection slot -- come back over the control channel.
    """

    def __init__(self, routes, route_limit, backlog=8, connection_limit=5):
        _bounded_int('backlog', backlog, 1, 32)
        _bounded_int('connection_limit', connection_limit, 1, 8)
        self._routes = validate_routes(routes, route_limit)
        self._route_limit = route_limit
        self._route_reserved = {name: route['reserved']
                                for name, route in self._routes.items()}
        self._route_shared = route_limit - sum(self._route_reserved.values())
        self._route_seats = {}                 # cid -> route name in use
        self._route_waiting = collections.deque()
        self._route_classifying = {}           # pid -> {cid: inspected}
        self._route_clients = {}               # cid -> (worker, conn)
        super().__init__(backlog=backlog, connection_limit=connection_limit)

    # ------------------------------------------------------------------ API

    def replace_router(self, label, timeout=3):
        """Start or replace the routing worker; return its ``Popen``."""
        return self.replace('routed_worker.py', label,
                            self._routes_json(), str(self._route_limit),
                            timeout=timeout)

    def route_snapshot(self):
        """Classifying, waiting and in-use state, callable from any thread."""
        with self._cond:
            classifying = []
            for pid, entries in self._route_classifying.items():
                for inspected in entries.values():
                    classifying.append((pid, inspected))
            in_use = {name: 0 for name in self._routes}
            for route in self._route_seats.values():
                in_use[route] += 1
            return {
                'classifying': classifying,
                'waiting': [(item.worker.popen.pid, item.route)
                            for item in self._route_waiting],
                'in_use': in_use,
            }

    def _routes_json(self):
        plain = {}
        for name, route in self._routes.items():
            entry = {'prefix': route['prefix'].hex(),
                     'primary': route['primary'],
                     'reserved': route['reserved']}
            if route['fallback'] is not None:
                entry['fallback'] = route['fallback']
            plain[name] = entry
        return json.dumps(plain, sort_keys=True)

    # ------------------------------------------------------------- acceptance

    def _dispatch_accepted(self, cid, conn, target):
        """Take the client over; its slot is counted from acceptance on."""
        self._route_clients[cid] = (target, conn)
        if target is None:
            self._pending.append((cid, conn))
            return True
        if not self._send_conn(cid, target, conn):
            self._pending.append((cid, conn))
        return True

    def _send_conn(self, cid, target, conn):
        try:
            socket.send_fds(target.control, [b'CONN %d\n' % cid],
                            [conn.fileno()])
        except OSError:
            return False
        return True

    def _hand_over(self, cid, target, conn):
        # Same as _send_conn but used by the base class while promoting.
        return self._send_conn(cid, target, conn)

    def _queued_delivered(self, cid, worker, conn):
        # Seat and slot accounting stays with the listener; keep the worker's
        # generic DONE-based connection set empty so the base monitor does
        # not also adjust ``_in_use`` when this worker exits.
        worker.conns.discard(cid)
        self._route_clients[cid] = (worker, conn)

    def close(self):
        with self._cond:
            for cid in list(self._route_clients):
                self._drop_client(cid)
            self._route_waiting.clear()
        super().close()

    # --------------------------------------------------------- worker events

    def _worker_line(self, worker, line):
        parts = line.split(b' ')
        kind = parts[0]
        pid = worker.popen.pid
        try:
            if kind == b'CLASSIFY' and len(parts) == 3:
                self._route_classifying.setdefault(pid, {})[int(parts[1])] = (
                    int(parts[2]))
            elif kind == b'WAIT' and len(parts) == 3:
                route = parts[2].decode('ascii', 'replace')
                if route in self._routes:
                    self._route_waiting.append(
                        _RouteWait(int(parts[1]), worker, route))
                    self._schedule()
            elif kind == b'CLASSIFIED' and len(parts) == 3:
                self._route_classifying.get(pid, {}).pop(int(parts[1]), None)
            elif kind == b'START' and len(parts) == 4:
                cid = int(parts[1])
                route = parts[2].decode('ascii')
                attempt = int(parts[3])
                if route not in self._routes:
                    return
                self._route_seats[cid] = route
                self._route_send(worker, b'GO %d %d\n' % (cid, attempt))
            elif kind == b'RETRY' and len(parts) == 2:
                self._route_send(worker, b'GO %d 2\n' % int(parts[1]))
            elif kind == b'END' and len(parts) == 2:
                cid = int(parts[1])
                self._route_seats.pop(cid, None)
                self._release_client(cid)
                self._schedule()
            elif kind == b'ERR' and len(parts) == 2:
                cid = int(parts[1])
                self._route_classifying.get(pid, {}).pop(cid, None)
                self._route_seats.pop(cid, None)
                self._drop_client(cid, send=b'ERR upstream\n')
                self._schedule()
            elif kind == b'REFUSE' and len(parts) == 2:
                cid = int(parts[1])
                self._route_classifying.get(pid, {}).pop(cid, None)
                self._drop_client(cid, send=b'ERR route\n')
        except (ValueError, KeyError, IndexError):
            return

    def _worker_gone(self, worker):
        pid = worker.popen.pid
        self._route_classifying.pop(pid, None)
        survivors = collections.deque()
        for item in self._route_waiting:
            if item.worker is worker:
                self._release_client(item.cid)
            else:
                survivors.append(item)
        self._route_waiting = survivors
        for cid, (owner, conn) in list(self._route_clients.items()):
            if owner is worker:
                del self._route_clients[cid]
                self._route_seats.pop(cid, None)
                self._in_use -= 1
                _close_silently(conn)
        self._wake_acceptor()
        self._schedule()

    # ------------------------------------------------------- client bookkeeping

    def _release_client(self, cid):
        """Forget a client whose routing worker closed it; close our copy."""
        entry = self._route_clients.pop(cid, None)
        if entry is not None:
            _close_silently(entry[1])
            self._in_use -= 1
            self._wake_acceptor()

    def _drop_client(self, cid, send=None):
        """Close the listener's client copy, optionally after answering."""
        entry = self._route_clients.pop(cid, None)
        if entry is None:
            return
        conn = entry[1]
        if send is not None:
            try:
                conn.settimeout(0.5)
            except OSError:
                pass
            try:
                conn.sendall(send)
            except OSError:
                pass
        _close_silently(conn)
        self._in_use -= 1
        self._route_seats.pop(cid, None)
        self._wake_acceptor()

    # ------------------------------------------------------------- seats/wait

    def _route_send(self, worker, text):
        try:
            socket.send_fds(worker.control, [text], [])
        except OSError:
            return False
        return True

    def _route_has_seat(self, name):
        # A granted-but-not-yet-started dial already holds its seat, exactly
        # like a connected one; both are counted in _route_seats.
        own = sum(1 for route_name in self._route_seats.values()
                  if route_name == name)
        if own < self._route_reserved[name]:
            return True                      # its own reservation has room
        # Seats beyond a route's reservation come from the shared pool.
        shared_used = sum(self._shared_used(route_name)
                          for route_name in self._routes)
        return shared_used < self._route_shared

    def _shared_used(self, name):
        own = sum(1 for route_name in self._route_seats.values()
                  if route_name == name)
        return max(0, own - self._route_reserved[name])

    def _schedule(self):
        """Grant free seats in arrival order, skipping ineligible waiters."""
        while len(self._route_seats) < self._route_limit:
            granted = False
            for item in list(self._route_waiting):
                if not self._route_has_seat(item.route):
                    continue
                self._route_waiting.remove(item)
                # Reserve the seat now so a later grant cannot overshoot while
                # the worker's START report is still in flight.
                self._route_seats[item.cid] = item.route
                if not self._route_send(item.worker,
                                        b'GRANT %d %s\n'
                                        % (item.cid,
                                           item.route.encode('ascii'))):
                    self._route_seats.pop(item.cid, None)
                    self._drop_client(item.cid)
                granted = True
                break
            if not granted:
                return


def _close_silently(conn):
    try:
        conn.close()
    except OSError:
        pass
