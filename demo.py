import socket
from pathlib import Path

from activation import Listener


if __name__ == '__main__':
    worker = Path(__file__).with_name('worker.py')
    with Listener() as listener:
        for generation in ('v1', 'v2'):
            with socket.create_connection(listener.address, timeout=3) as client, client.makefile('rb') as reader:
                client.sendall(b'queued before worker start\n')
                child = listener.start(worker, generation)
                print(reader.readline().decode().strip())
                if child.wait(timeout=3):
                    raise RuntimeError('worker failed')
