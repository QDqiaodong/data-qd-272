import socket
import unittest
from pathlib import Path

from activation import Listener


WORKER = Path(__file__).with_name('worker.py')


class ActivationTests(unittest.TestCase):
    def test_queued_connections_reach_successive_workers_at_same_address(self):
        with Listener() as listener:
            for label in ('first', 'second'):
                with socket.create_connection(listener.address, timeout=3) as client, client.makefile('rb') as response:
                    client.sendall(b'queued\n')
                    child = listener.start(WORKER, label)
                    self.assertEqual(response.readline(), label.encode() + b':queued\n')
                    self.assertEqual(child.wait(timeout=3), 0)

    def test_live_worker_blocks_second_start_and_bad_framing_is_rejected(self):
        with Listener() as listener:
            with socket.create_connection(listener.address, timeout=3) as client, client.makefile('rb') as response:
                child = listener.start(WORKER, 'worker')
                with self.assertRaises(RuntimeError):
                    listener.start(WORKER, 'extra')
                client.sendall(b'no newline')
                client.shutdown(socket.SHUT_WR)
                self.assertEqual(response.readline(), b'ERR framing\n')
                self.assertEqual(child.wait(timeout=3), 0)
        with self.assertRaises(RuntimeError):
            listener.start(WORKER, 'closed')
