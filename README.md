# TCP socket activation

`Listener` owns a TCP listening socket on loopback. Calling `start(worker, *args)` launches a real Python process with only the listening descriptor explicitly passed. A client can connect and send a request before the worker starts. After that worker exits, a new one can consume connections at the same address. The included one-request worker uses newline-terminated messages of at most 256 bytes, returning its label and the request or an explicit framing error.

This baseline requires POSIX descriptor passing and supports one worker at a time. It retains pending connections in the kernel backlog. Already accepted connections remain with the process that accepted them. The demo uses made-up requests and local sockets only.

Python 3.9+ with the standard library.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
```

```text
v1:queued before worker start
v2:queued before worker start
```
