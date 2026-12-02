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

## Managed sessions across retirement

`SessionListener(backlog=8, connection_limit=2, send_buffer=None)` is the session mode for a deployment agent that keeps sending requests over one long-lived TCP connection. The listener process itself owns every accepted client socket for the whole life of the session and relays raw request bytes to a worker generation over a private control channel; the client never sees a reconnect when the processing generation is replaced. The existing `ManagedListener`, `Listener`, `worker.py --managed` and all other workers keep their original interfaces and fd-passing rules.

```python
from activation import SessionListener, TransitionError

with SessionListener(backlog=8, connection_limit=2, send_buffer=4096) as sessions:
    current = sessions.replace('worker.py', 'v1')   # worker.py has a built-in
                                                    # session echo handler
    # clients connect to sessions.address and speak the LF request protocol
    ...
    new = sessions.replace('/srv/my_session_worker.py', 'v2',
                          'config.json', timeout=3)
```

`backlog` (1–32) and `connection_limit` (1–8) use the same bounds and `TypeError`/`ValueError` conventions as `ManagedListener`; `label` (1–32 ASCII bytes), at most eight string arguments (each ≤256 UTF-8 bytes) and `timeout` (a number, booleans rejected, `0 < timeout <= 10`) are validated exactly like `ManagedListener.replace`. `send_buffer` is `None` or an integer in 1024–65536 (booleans rejected): when set it is passed as the `SO_SNDBUF` request on each accepted server-side TCP socket, and Linux may double or clamp the real value.

### Session worker contract

A new-mode script is started as `python your_worker.py --session CONTROL_FD LABEL [ARGS...]` and calls `run_session_worker(initialize, handle)` from `worker.py`:

```python
from worker import run_session_worker


def initialize(label, *args):
    # Runs once inside the candidate process; return the per-generation
    # application state, or raise to fail the startup.
    return {'label': label, 'config': args[0]}


def handle(state, request):
    # request is one raw LF-terminated line, at most 256 bytes incl. LF.
    # Return the complete response as 1..131072 raw bytes; the listener
    # writes those bytes verbatim on the original client connection.
    return state['label'].encode('ascii') + b':' + request


if __name__ == '__main__':
    run_session_worker(initialize, handle)
```

Each request line contains its trailing LF and is at most 256 bytes. Clients may pipeline arbitrarily many requests and the session never has a total request cap: responses are concatenated in request order on the one connection. An overlong line, or a final line truncated by the client's write-half-close, makes the listener deliver every earlier response first and then send `ERR framing\n` and close. A clean write-direction EOF likewise waits for the earlier responses. If `handle` raises or returns something that is not 1–131072 bytes of bytes-like data, that request gets `ERR handler\n` and only its session is closed; other sessions are unaffected.

### Per-session flow control and global slots

Each session has at most one request that has been started in a worker and whose complete response has not yet been collected; while it is in flight at most 256 bytes of later input are staged in the listener. A client that stops reading or keeps sending therefore blocks on its own TCP backpressure (the listener stops reading that socket once the staging budget is full) and cannot stall other sessions. The listener accepts at most `connection_limit` open TCP connections across all generations; a handover keeps the same connection counting as one slot for its whole lifetime, and once the slots are full new clients complete their handshake in the kernel listen queue of the unchanged address instead of being accepted and queued in a process. At most two worker generations exist at once and an unreaped child still occupies a slot.

### Replacement boundary and snapshot

`snapshot()` is safe to call from another thread and returns:

```python
{'active': <current pid or None>,      # generation owning traffic eligibility
 'starting': <candidate pid or None>,  # candidate before the cutover is effective
 'draining': <old pid or None>,        # old gen that yielded but is exiting/reaping
 'in_use': <accepted, open connections>,
 'phase': 'idle' | 'starting' | 'quiescing',
 'pending_output': <sessions with a complete response whose bytes are still
                     in the listener's user-space send queue>}
```

The first generation becomes active as soon as its `initialize` succeeds and `READY` is sent. A later `replace` starts the candidate (`phase='starting'`); when initialization succeeds the listener enters `quiescing`: the old generation must not start new requests and the candidate processes no business, while requests already started in the old generation run to their complete response or a definitive error. Only after that gate is empty does the cutover commit atomically: the candidate becomes `active`, the old generation becomes `draining` and is told to exit, and all subsequent requests — including complete or partially received requests that were waiting — go to the new generation with their bytes and per-connection order intact. A response whose bytes are still queued because the client is not reading already releases the old generation's processing eligibility: the old process exits and is reaped while those bytes are still flushed on the original connection, ahead of the new generation's responses for that same connection.

`replace` returns the new generation's `subprocess.Popen` only after the cutover commits. Failures raise `TransitionError`:

- `startup-failed` — the candidate's `initialize` raised, it sent `INIT-ERR`, or it disconnected/exited before the cutover became effective (including being killed while `quiescing`). The candidate is terminated and reaped, the old generation regains eligibility, and all original connections, in-flight requests, pending output and unprocessed input are preserved; started requests are never re-executed.
- `startup-timeout` — initialization plus the quiescing gate did not complete within the single `timeout` deadline (for example a handler outlives the deadline). The candidate is reaped and the old generation keeps the session and finishes the blocked request afterwards.
- `busy` — another replacement is already in progress or two generation slots are still occupied by unreaped processes. No process is started by the rejected call.

An active generation that exits without warning may have the sessions with requests still in flight to it disconnected; those started requests are not redone, while sessions with only queued input remain for the next generation. `close()` stops the acceptor, closes every client connection and terminates/reaps all worker generations.

### On-call playbook

When a deployment update calls `replace` and gets an error:

1. **`busy`** — an update is already running or the previous generation has not been reaped yet. This is transient and nothing was launched for the rejected call. Poll `snapshot()` until `phase == 'idle'` and `draining is None` (the old process exited after its started work), then call `replace` again. Do not start a second updater concurrently.
2. **`startup-failed`** — the candidate failed initialization or died during the quiescing window. The platform already cleaned up the candidate and left the old generation serving; client connections and in-flight work are intact. Read the candidate worker's stderr and the `initialize()` error detail (available on the exception via `str(exc)`), fix the worker script or its arguments, and retry `replace`. The failed candidate never handled business.
3. **`startup-timeout`** — either candidate startup was too slow or an already-started old-generation handler did not finish inside `timeout` (default 3 s, maximum 10 s). The candidate was killed and reaped and the old generation still owns the affected sessions; release or fix the long-running handler (the test fixture uses explicit signals for exactly this) and let the old responses drain, then retry. For genuinely slow initialization use a larger `timeout`; the same deadline covers startup and the quiescing wait.

The automated acceptance for this mode is `test_session.py`: it drives real TCP clients and `session_fixture.py` subprocesses through the two scripted handover scenarios (a killed `vbad` candidate with A/B/C slot and queue checks, then a `v2` cutover with a 128 KiB pending response, ordered cross-generation responses on one connection and the queued C client admitted after A's half-close) plus the `startup-timeout` recovery and framing/error/staging regressions.

```sh
python3 -m unittest -v test_session.py
python3 demo_session.py
```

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

## Routed shared entry

`RoutedListener(routes, route_limit, backlog=8, connection_limit=5)` keeps one managed entry whose clients are routed to different loopback downstreams by the first bytes they write. It keeps `address`, `snapshot()`, `close()` and the context-manager use of `ManagedListener`; `replace_router(label, timeout=3)` starts or replaces the actual routing worker and returns its `subprocess.Popen`, following the same takeover, failure, draining and global `connection_limit` rules.

```python
from activation import RoutedListener

routes = {
    'build': {'prefix': b'GET /build', 'primary': 7001, 'reserved': 1},
    'bulk':  {'prefix': b'GET /b', 'primary': 7002,
              'fallback': 7003, 'reserved': 0},
}
with RoutedListener(routes, route_limit=2) as listener:
    worker = listener.replace_router('v1')
    # clients connect to listener.address and send their first bytes
```

A route maps a name (1–32 ASCII bytes of letters, digits, `_` or `-`) to a `prefix` (1–32 distinct bytes), a `primary` port and an optional `fallback` port (both 127.0.0.1, 1–65535, and different), plus an integer `reserved` seat count. `route_limit` (1–8) is the total number of downstream seats shared by both generations; the reservations may not exceed it. Invalid configurations raise `TypeError`/`ValueError` in the constructor, before any listener is opened; the same table is used for the whole lifetime of the instance. Integers reject booleans.

The longest matching prefix wins. TCP may split the first bytes anywhere, so while a longer candidate could still match a complete shorter one the worker waits for the next bytes (or the client's write-side EOF). At EOF the longest complete prefix is chosen. With no match the client receives `ERR route\n` and is closed without any downstream dial.

**How a client ends sending.** A client finishes its request with `client.shutdown(socket.SHUT_WR)` (a half-close), not by closing the socket: the forward EOF is forwarded after every queued byte, while the reverse direction stays open for the response. A normal EOF on either side shuts down only that direction. A full close ends the seat when both directions have finished.

**Seats.** A seat is counted from the first dial until the downstream socket closes in both directions, and stays with the connection through a successful handover. Occupied seats on a route count against its own reservation first, the excess against the shared pool; the shared pool is `route_limit` minus the sum of reservations. Waiting connections are granted in the order their route decision was recorded, skipping any that cannot be seated yet (their position is kept), so a `build` client can use its reserved seat past a `bulk` client that is waiting for an exhausted shared pool while `bulk` clients that are ready keep their relative order. `snapshot()` and `route_snapshot()` (both callable from another thread) report live pids, `classifying` as `(worker_pid, inspected_bytes)` pairs, `waiting` as `(worker_pid, route_name)` in queue order, and `in_use` per route; they never include client payload.

**Dials and failures.** The primary is tried first; if it fails explicitly or does not connect within a three-second dial limit and a `fallback` is configured, one retry uses the same connection and seat. Once the TCP connect completes only that one downstream is used. If every attempt fails the client receives `ERR upstream\n` and its waiting entry, connections and seat are cleared. If the routing worker exits unexpectedly, its seats and waiting entries are reclaimed, its already received clients drop with it, and waiters of the other generation carry on.

`demo_routed.py` prints the real bytes, waiting order, per-route seat counts and the handover sequence described above.

### Worker event channel

`routed_worker.py` is the managed worker started by `replace_router`. It reads the first bytes, reports `CLASSIFY`/`WAIT`/`CLASSIFIED` to the listener, then dials only after a `GRANT` (no seat yet) and `GO` (seat recorded). It reports `START`/`RETRY` for the dial attempts, `REFUSE` for no match, `ERR` when both attempts fail, and `END` when a connected stream is over in both directions (which frees the seat and the connection slot). Forwarding supports backpressure and half-closes in both directions, buffering at most 4096 user-space bytes per connection and direction including bytes of a consumed but not yet forwarded prefix. `Listener`, `ManagedListener.replace`, `worker.py` and `mux_worker.py` keep working unchanged.

## Offline artifact reader

`artifact_worker.py` is an optional managed worker for deployments that mostly read an index, metadata and a few data segments of a build artifact. The deployer verifies and publishes a set of blocks ahead of time; those blocks stay readable after one of the artifact's two mirrors stops serving correct bytes. A client can also fill a block on demand, and every byte answered was checked against the trusted local manifest by this worker.

```python
from activation import ManagedListener

with ManagedListener(connection_limit=4) as listener:
    worker = listener.replace('artifact_worker.py', 'artifact',
                              'manifest.json', '7001', '7002', '8')
    # clients connect to listener.address and send one request line
```

Startup arguments are the manifest path, the primary and backup mirror ports (different, 127.0.0.1, 1–65535) and `cache_blocks`, the number of blocks this worker may publish (1–128; a short final block uses one slot). The cache lives only as long as this managed generation. The manifest is a trusted local UTF-8 JSON file of at most 1 MiB with one to 32 artifacts keyed by a name of 1–32 letters, digits, `_` or `-`:

```json
{
  "index": {"length": 20500,
            "sha256": "…64 lowercase hex chars of the whole artifact…",
            "blocks": ["…sha256 of block 0…", "…block 1…", "…"]}
}
```

The first blocks are 4096 bytes and the last one is the actual remainder, so the block list has `ceil(length / 4096)` entries and indexes start at 0. An invalid manifest or configuration makes `replace()` raise `TransitionError('startup-failed')`, like any other worker that fails `initialize()`.

Clients send one LF-terminated ASCII request of at most 512 bytes per connection, then may half-close and read until EOF:

```sh
printf 'WARM index 0,4\n' | nc 127.0.0.1 7000
printf 'READ OFFLINE index 0:4096,16384:16\n' | nc 127.0.0.1 7000
printf 'READ ONLINE index 0:4096,16384:16\n' | nc 127.0.0.1 7000
```

- `WARM artifact index[,index...]` publishes 1–16 distinct blocks as one group and answers `OK`. Blocks already published need neither a mirror nor a new slot. If a mirror cannot supply every missing block the answer is `ERR unavailable`; if the group verifies but the cache would exceed `cache_blocks` at publish time the answer is `ERR capacity`. Neither failure changes what is published.
- `READ OFFLINE artifact start:length[,start:length...]` serves 1–16 ranges using only published blocks, without contacting any mirror. If any covered block is not published it answers `ERR offline` and touches nothing.
- `READ ONLINE artifact start:length[,start:length...]` serves the same ranges, reusing published blocks and temporarily fetching and verifying the rest from the primary, then the backup (at most one request per mirror). If the missing blocks cannot all be verified it answers `ERR unavailable`. The temporary fill is not published, so it does not change offline availability; the whole reply is verified before the first byte is sent.

Ranges must be in bounds with `length > 0`, cover at most 16 distinct blocks and total at most 65536 bytes; overlapping or repeated ranges are delivered in request order. Syntax errors, unknown artifact names and out-of-range requests answer `ERR syntax`, `ERR artifact` and `ERR range`. Mirrors are asked with one `BLOCKS artifact index[,index...]` request per connection, answered by `DATA <index> <length>` frames followed by the block bytes and EOF, or a bare `MISS`; a block is only accepted when its length and SHA-256 match the manifest.

## Event subscription worker

`event_worker.py` is a managed worker for publishing build/deployment events on a loopback TCP entry and letting subscribers catch up across public-history rotation. A publisher commits whole batches without waiting for any subscriber; an already admitted subscription keeps delivering its matching events in order even after those records have left the public history, until they are acknowledged or its backlog overflows.

```python
from activation import ManagedListener

with ManagedListener(connection_limit=8) as listener:
    listener.replace('event_worker.py', 'events',
                     'build,deploy,noise', '4', '4')
    # args: TOPICS (comma list, 1..8 distinct names of 1..24
    #       ASCII letters/digits/_/-), RETAIN 1..256 (public events
    #       kept across all topics), PENDING 1..64 (owed matching
    #       events per subscription)
```

Invalid topic tables or out-of-range/non-decimal `retain`/`pending` make `replace()` raise `TransitionError('startup-failed')` through the same startup failure path as the other workers. Publishers and subscribers share the listener's `connection_limit` seats (at most eight total here). Sequence numbers, history and subscriptions live only in the worker process and disappear when it exits; an old position can renew a subscription only inside that same generation.

### Wire protocol

Every header is an LF-terminated ASCII line of at most 128 bytes including the LF; integers are unsigned decimal. A body is the fixed number of raw bytes named by its header, with no separator before the next line, and TCP may split anywhere. The first successful `PUB` or `SUB` fixes the connection role: publishers then send only `PUB`; subscribers only `NEXT` and `ACK`.

- `PUB <count>\n` followed by `count` × (`ITEM <topic> <length>\n` + body), `count` 1–8 and each body 1–16384 bytes. A complete valid batch commits atomically with contiguous sequences starting at 1 and answers `OK <first> <last>\n`; batches from different publishers commit in one common order. An unknown topic answers `ERR topic\n`; a malformed request, wrong role, overlong header or EOF mid-batch answers `ERR syntax\n`; both close the connection. A commit past `2^63-1` rejects the whole batch with `ERR sequence\n`.
- `SUB <after> <topic>[,<topic>...]\n` (1–8 distinct topics) answers `CURSOR <after> <fence>\n`, where `fence` is the last committed sequence at the admission boundary and the initial backlog is the matching public-history events with `after < seq <= fence`. Admission errors close the connection: `ERR future <fence>` when `after > fence`; `ERR gap <floor> <fence>` when `after` is below the highest sequence already evicted for the selected topics (`floor`, 0 if nothing was evicted); `ERR backlog <count> <fence>` when the initial matching count exceeds `pending`.
- `NEXT <limit>\n` (1–8) returns `EVENTS <count>\n` followed by `EVENT <seq> <topic> <length>\n` and that record's raw bytes (each header immediately followed by its body), or `EMPTY <tail>\n` with the global commit boundary used for the decision. Every non-empty reply must be closed by `ACK <last_seq>\n`; the reply is `ACKED <seq>\n` and the group is released. Re-ACKing a position at or below the current ack position returns the current `ACKED` position; ACKing a non-last record of the open group or issuing `NEXT` while a group is unacked answers `ERR ack\n` and leaves state unchanged. Unacked records still count against `pending`.
- If a commit pushes a live subscription's total owed matching events over `pending`, that subscription is permanently killed and its backlog released; its next `NEXT`/`ACK` gets `ERR lag <last_ack>\n` and the connection closes (`last_ack` is its last confirmed position, initially `after`). A response already being written is finished; an ACK arriving after the kill cannot revive it.

### Minimal publish, subscribe and acknowledge example

```python
import socket

from activation import ManagedListener


def reader_for(sock):
    return sock.makefile('rb')


with ManagedListener(connection_limit=8) as listener:
    listener.replace('/path/to/event_worker.py', 'events',
                     'build,deploy,noise', '4', '4')
    address = listener.address

    # --- Publisher: one batch; each ITEM line is immediately followed by
    #     exactly its declared body bytes.
    pub = socket.create_connection(address, timeout=5)
    pub_r = reader_for(pub)
    pub.sendall(b'PUB 2\n'
                b'ITEM build 5\nhello'
                b'ITEM deploy 2\nv1')
    print(pub_r.readline())          # b'OK 1 2\n'
    pub.close()

    # --- Subscriber: resume from processed position 0, topic build only.
    sub = socket.create_connection(address, timeout=5)
    sub_r = reader_for(sub)
    sub.sendall(b'SUB 0 build\n')
    print(sub_r.readline())          # b'CURSOR 0 2\n'

    sub.sendall(b'NEXT 8\n')
    print(sub_r.readline())          # b'EVENTS 1\n'
    event_header = sub_r.readline().split()
    seq, topic, length = int(event_header[1]), event_header[2], int(event_header[3])
    body = sub_r.read(length)        # exactly the raw event bytes
    print(seq, topic, body)          # 1 b'build' b'hello'

    # The group is processed only once its last record is acknowledged.
    sub.sendall(b'ACK %d\n' % seq)
    print(sub_r.readline())          # b'ACKED 1\n'

    sub.sendall(b'NEXT 8\n')
    print(sub_r.readline())          # b'EMPTY 2\n'  (tail = last commit)
    sub.close()
```

Run the automated acceptance and regression cases with:

```sh
python3 -m unittest -v test_event.py
```

The suite drives real worker processes and sockets, including the three scripted rotation scenarios (stalled half-batch concurrent with successful publishes, `ERR gap 3 8`/`ERR gap 13 17`, `ERR lag 0`, delivery of the rotated-out seq 13, and the maximum-config 48 MiB noise flood with a Linux `VmHWM` growth check below 28 MiB).

### Recovering after `ERR gap` and `ERR lag`

Keep the last sequence you have fully processed and acknowledged (`last_ack`; a fresh subscription starts at its `SUB <after>` value). On a reconnect:

1. **`ERR gap <floor> <fence>`** — the public history no longer contains the matching events up to `floor` for your topics, so no new subscription can replay that prefix. Reconnect and send `SUB <floor> <topics>` (or `SUB <your_last_ack> <topics>` when that position is already at or above `floor`). The reported `floor` is the safe resume point; events below it are gone for this worker generation.
2. **`ERR lag <last_ack>`** — the old subscription exceeded its owed-backlog cap and was destroyed; the payload is its final confirmation position. Open a new connection and send `SUB <last_ack> <topics>`. If that answers `ERR gap <floor> <fence>`, rotation has passed the confirmation position while the subscription was dead, so apply step 1 with the new `floor` and continue from there.
3. Within the same worker generation a reconnect at a valid position re-selects whatever matching events remain in public history; a subscription that was never killed can instead keep its connection and simply complete the pending `ACK`/`NEXT` cycle. After a worker exit or managed handover to a new generation the sequence restarts at 1, so an old position is rejected with `ERR future <fence>`; start the new generation from `0` (or the new fence) and treat the old sequence space as closed.

Python 3.9+ with the standard library.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python -m unittest -v test_event.py
.venv/bin/python -m unittest -v test_session.py
.venv/bin/python demo.py
.venv/bin/python demo_managed.py
.venv/bin/python demo_session.py
.venv/bin/python demo_mux.py
.venv/bin/python demo_routed.py
```

```text
v1:queued before worker start
v2:queued before worker start
```
