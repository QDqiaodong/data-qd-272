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

## Multiplexing worker

`mux_worker.py` is an optional managed worker that funnels every accepted client connection through a single uplink TCP connection to an aggregator. Local clients still speak plain TCP; the aggregator sees one framed stream per client on the shared uplink.

```python
from activation import ManagedListener

with ManagedListener(connection_limit=8) as listener:
    worker = listener.replace('mux_worker.py', 'mux', '9000')
    # clients connect to listener.address as usual; the aggregator accepts
    # one TCP connection on 127.0.0.1:9000 and speaks the frame protocol
```

The last argument is the aggregator's `127.0.0.1` port (decimal, 1–65535). The worker keeps at most one uplink connection at a time and reuses it while idle; up to `connection_limit` clients (at most eight) are multiplexed onto it.

### Frames on the uplink

Every frame is a 7-byte header — 1-byte type, 4-byte unsigned stream id, 2-byte unsigned payload length, all network byte order — followed by the payload. TCP may split or merge frames at any byte boundary. Stream ids start at 1 and increase per uplink connection; each local connection gets one `OPEN`, and ids are never reused on the same uplink.

| type | direction | payload |
| --- | --- | --- |
| `1 OPEN` | worker → aggregator | empty: allocate a stream |
| `2 OPEN_OK` | aggregator → worker | uint32 initial send credit, 0–4096 |
| `3 DATA` | both | 1–1024 bytes of stream data |
| `4 WINDOW` | both | uint32 added credit for the sender, 1–4096 |
| `5 FIN` | both | empty: this direction is finished |
| `6 RESET` | both | empty: abort the stream |

Rules the aggregator must follow:

- **Credit.** Send `OPEN_OK` before anything else for a stream (or `RESET` to refuse it). Each direction is limited to at most 4096 outstanding data bytes of credit. Right after `OPEN_OK` the worker grants its first 4096 reverse bytes with a `WINDOW`; afterwards it returns credit only for bytes actually written to the local socket (possibly batched, including the final bytes after a reverse `FIN`). Never send `DATA` beyond the credit you hold, and never let either direction's available credit exceed 4096: the worker resets only the offending stream (`RESET`) and keeps the others. The same applies to a duplicate `OPEN_OK` or to `DATA`/`WINDOW`/`FIN` before `OPEN_OK`.
- **Half-close.** `FIN` ends one direction; the other keeps flowing. The worker delivers all prior reverse data to the local client before closing that half, and sends its own `FIN` only after the last local bytes — even when the final `DATA` exactly spent the credit.
- **Failure scope.** `RESET` aborts one stream; late well-formed frames for a closed stream are discarded. An unassigned stream id, an `OPEN` from the aggregator, an unknown type, a length that does not match the type, or an uplink that ends mid-frame tears down the whole link instead: every local stream of the link is closed and nothing is replayed. The next client dials a fresh uplink with its own stream-id space; if that dial fails, only the clients waiting for it are closed and later clients may retry.

`demo_mux.py` shows two clients sharing one uplink, printing the real frames, echoed data and EOFs.

Python 3.9+ with the standard library.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
.venv/bin/python demo_managed.py
.venv/bin/python demo_mux.py
```

```text
v1:queued before worker start
v2:queued before worker start
```
