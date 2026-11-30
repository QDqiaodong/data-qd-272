# TCP socket activation

`Listener` owns a TCP listening socket on loopback. Calling `start(worker, *args)` launches a real Python process with only the listening descriptor explicitly passed. A client can connect and send a request before the worker starts. After that worker exits, a new one can consume connections at the same address. The included one-request worker uses newline-terminated messages of at most 256 bytes, returning its label and the request or an explicit framing error.

This baseline requires POSIX descriptor passing and supports one worker at a time. It retains pending connections in the kernel backlog. Already accepted connections remain with the process that accepted them. The demo uses made-up requests and local sockets only.

## Managed handover

`ManagedListener(backlog=8, connection_limit=2)` keeps one loopback address served across up to two managed worker generations. `replace(worker_path, label, *args, timeout=3)` starts the next generation and returns its `subprocess.Popen` only after the candidate initialized and actually owns new connections; the first generation is started the same way. After a successful handover the old generation becomes `draining`: it keeps serving the connections it already accepted (even slowly completed ones) and exits on its own once they are done, while new and previously unaccepted connections go only to the new active generation.

Accepted-but-open connections across all generations never exceed `connection_limit`; further clients wait in the kernel listen queue of the same address instead of being accepted and refused. If the active generation dies, its slots are reclaimed, its accepted connections drop, and queued connections wait for the next generation. `snapshot()` returns `{'active', 'starting', 'draining', 'in_use'}` with current pids and the total occupied slots, callable from any thread.

Managed workers are scripts started as `python worker.py --managed FD LABEL [ARGS...]` that call `run_managed(initialize, handle)` from `worker.py`. `initialize(label, *args)` returns the process state or raises to fail the startup; `handle(state, connection)` serves one accepted connection per call and may be a plain synchronous function. The included `worker.py` also runs managed, keeping the `label:request` / `ERR framing` protocol.

```python
from activation import ManagedListener, TransitionError

with ManagedListener(connection_limit=2) as listener:
    try:
        current = listener.replace('worker.py', 'v1')
    except TransitionError as exc:
        if exc.reason == 'busy':
            # A replacement is already running or two generations (including
            # an exited one not yet reaped) still occupy the worker slots.
            # Nothing was started; wait for a generation to exit, then retry.
            pass
        else:
            # 'startup-failed' or 'startup-timeout': the candidate was
            # terminated and reclaimed; the previous generation keeps serving.
            pass
```

`demo_managed.py` walks through a failing candidate, a killed active generation and a successor takeover, printing real pids, responses, slot usage and the kernel listen-queue depth.

Python 3.9+ with the standard library.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
.venv/bin/python demo_managed.py
```

```text
v1:queued before worker start
v2:queued before worker start
```
