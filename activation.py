"""Keep a listening socket available across separate worker processes."""

import collections
import errno
import itertools
import select
import socket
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
        failure = None
        with self._cond:
            while (worker.state == 'starting' and not worker.ready
                   and not worker.failed and not self._closed):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._cond.wait(remaining)
            if (worker.state == 'starting' and worker.ready
                    and not worker.failed and not self._closed):
                self._promote_locked(worker)
                self._cond.notify_all()
            else:
                if worker.failed or worker.state != 'starting':
                    failure = TransitionError(
                        'startup-failed', self._failure_detail(worker))
                elif self._closed:
                    failure = RuntimeError('listener is closed')
                else:
                    failure = TransitionError(
                        'startup-timeout',
                        'worker %r did not take over within %.3f seconds'
                        % (worker.label, timeout))
                worker.state = 'doomed'
        if failure is None:
            self._wake_acceptor()
            return
        self._retire(worker)
        raise failure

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
            try:
                socket.send_fds(worker.control, [b'CONN %d\n' % cid], [conn.fileno()])
            except OSError:
                break
            self._pending.popleft()
            worker.conns.add(cid)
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
        control = worker.control
        buffered = b''
        try:
            while True:
                data = control.recv(4096)
                if not data:
                    break
                buffered += data
                while b'\n' in buffered:
                    line, buffered = buffered.split(b'\n', 1)
                    self._worker_message(worker, line)
        except OSError:
            pass
        # The control channel is gone.  A drained worker shuts it down just
        # before exiting, so allow a grace period before cleaning up a
        # worker that closed the channel but refuses to leave.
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
        self._wake_acceptor()
        try:
            control.close()
        except OSError:
            pass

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
            if target is not None:
                try:
                    socket.send_fds(target.control, [b'CONN %d\n' % cid], [conn.fileno()])
                except OSError:
                    target = None
            if target is None:
                # No usable active generation right now: keep the connection
                # (it already counts against the limit) for the next one.
                self._pending.append((cid, conn))
            else:
                target.conns.add(cid)
                conn.close()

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
