"""Minimal one-request worker for the inherited listener example."""

import socket
import sys


def serve(fd, label):
    with socket.socket(fileno=fd) as listener:
        listener.settimeout(5)
        connection, _ = listener.accept()
        with connection, connection.makefile('rb') as request:
            connection.settimeout(5)
            line = request.readline(257)
            if not line.endswith(b'\n') or len(line) > 256:
                connection.sendall(b'ERR framing\n')
                return
            connection.sendall(label.encode('ascii') + b':' + line)


if __name__ == '__main__':
    serve(int(sys.argv[1]), sys.argv[2])
