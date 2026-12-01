"""Deployment sidecar that reads verified blocks of a build artifact offline.

Started by a ``ManagedListener`` as::

    artifact_worker.py --managed FD LABEL MANIFEST PRIMARY_PORT BACKUP_PORT
                                                      CACHE_BLOCKS

``MANIFEST`` is a trusted local UTF-8 JSON file (at most 1 MiB) with one or
more entries keyed by artifact name::

    {"pack": {"length": 20500,
              "sha256": "<sha256 of every byte>",
              "blocks": ["<sha256 of block 0>", ...]}}

Earlier blocks are 4096 bytes, the last one the actual remainder.  Every
block the worker publishes or delivers is checked against these digests;
bytes arriving from a mirror are never trusted directly.

Clients speak one LF-terminated ASCII request per connection (at most 512
bytes)::

    WARM pack 1,2                       publish blocks for later offline use
    READ OFFLINE pack 0:4096,4096:20    only published blocks, no mirror
    READ ONLINE pack 0:4096,4096:20     published blocks plus a temporary fill

Replies are ``OK`` plus a newline (and the requested bytes for reads), or
one of ``ERR syntax``, ``ERR artifact``, ``ERR range``, ``ERR offline``,
``ERR unavailable`` and ``ERR capacity``.  The connection is closed after
the reply.

Mirrors are read with ``BLOCKS artifact index[,index...]`` on a fresh
connection; the primary is asked first and only the still missing blocks
are asked of the backup, one request per mirror.  Replies are
``DATA <index> <length>`` frames followed by those bytes, ending at EOF, or
a bare ``MISS``.  A block counts only when both its declared length and
digest match the manifest.  Reads are streamed block by block, so a 4 MiB
artifact is never held in user space as a whole.
"""

import hashlib
import json
import socket
import string
import threading
import time

from worker import run_managed

BLOCK_SIZE = 4096
MAX_ARTIFACT = 4194304
MAX_MANIFEST = 1024 * 1024
MAX_CACHE_BLOCKS = 128
MAX_ITEMS = 16
MAX_RESPONSE = 65536
MAX_REQUEST = 512
REQUEST_SECONDS = 5.0
MIRROR_SECONDS = 3.0
NAME_CHARS = frozenset(string.ascii_letters + string.digits + '_-')


class ArtifactError(Exception):
    """A request is answered with ``ERR <kind>``."""

    def __init__(self, kind):
        self.kind = kind
        super().__init__(kind)


class ManifestError(Exception):
    """Invalid configuration or manifest: the managed startup fails."""


# ------------------------------------------------------------------ manifest


def _is_int(value, low, high):
    return (not isinstance(value, bool) and isinstance(value, int)
            and low <= value <= high)


def _is_sha256(value):
    return (isinstance(value, str) and len(value) == 64
            and all(ch in '0123456789abcdef' for ch in value))


def load_manifest(path):
    """Read and fully validate the trusted manifest before serving."""
    try:
        with open(path, 'rb') as handle:
            raw = handle.read(MAX_MANIFEST + 1)
    except OSError as exc:
        raise ManifestError('cannot read manifest: %s' % exc) from None
    if len(raw) > MAX_MANIFEST:
        raise ManifestError('manifest exceeds 1 MiB')
    try:
        text = raw.decode('utf-8')
    except UnicodeDecodeError:
        raise ManifestError('manifest is not UTF-8') from None
    try:
        data = json.loads(text)
    except ValueError as exc:
        raise ManifestError('manifest is not valid JSON: %s' % exc) from None
    if not isinstance(data, dict):
        raise ManifestError('manifest must be a JSON object')
    if not 1 <= len(data) <= 32:
        raise ManifestError('manifest must contain 1..32 artifacts')
    artifacts = {}
    for name, spec in data.items():
        if not isinstance(name, str) or not 1 <= len(name) <= 32:
            raise ManifestError('artifact names must be 1..32 chars')
        if not set(name) <= NAME_CHARS:
            raise ManifestError('artifact name %r may only use letters, '
                                'digits, _ and -' % name)
        if not isinstance(spec, dict):
            raise ManifestError('artifact %r must be an object' % name)
        for key in ('length', 'sha256', 'blocks'):
            if key not in spec:
                raise ManifestError('artifact %r is missing %s' % (name, key))
        length = spec['length']
        if not _is_int(length, 1, MAX_ARTIFACT):
            raise ManifestError('artifact %r length must be an integer '
                                '1..4194304' % name)
        if not _is_sha256(spec['sha256']):
            raise ManifestError('artifact %r sha256 must be 64 lowercase '
                                'hex chars' % name)
        blocks = spec['blocks']
        if not isinstance(blocks, list):
            raise ManifestError('artifact %r blocks must be a list' % name)
        expected = (length + BLOCK_SIZE - 1) // BLOCK_SIZE
        if len(blocks) != expected:
            raise ManifestError('artifact %r needs %d block digests, got %d'
                                % (name, expected, len(blocks)))
        if not all(_is_sha256(block) for block in blocks):
            raise ManifestError('artifact %r block digests must be 64 '
                                'lowercase hex chars' % name)
        artifacts[name] = {'length': length, 'sha256': spec['sha256'],
                           'blocks': list(blocks)}
    return artifacts


def block_length(artifact, index):
    """Byte length of block *index*: 4096, or the final remainder."""
    if index < len(artifact['blocks']) - 1:
        return BLOCK_SIZE
    return artifact['length'] - BLOCK_SIZE * index


def verify_block(artifact, index, data):
    return (len(data) == block_length(artifact, index)
            and hashlib.sha256(data).hexdigest() == artifact['blocks'][index])


# ------------------------------------------------------------------- mirrors


def _mirror_blocks(port, name, artifact, indices):
    """Ask one mirror for blocks; return the verified subset as a dict.

    The reply is abandoned at the first unknown index, duplicate index or
    unparseable frame; blocks authenticated before that stay valid.
    """
    wanted = set(indices)
    verified = {}
    try:
        sock = socket.create_connection(('127.0.0.1', port),
                                        timeout=MIRROR_SECONDS)
    except (OSError, ValueError):
        return verified
    deadline = time.monotonic() + MIRROR_SECONDS
    try:
        sock.settimeout(MIRROR_SECONDS)
        request = (b'BLOCKS ' + name.encode('ascii') + b' '
                   + b','.join(b'%d' % index for index in indices) + b'\n')
        sock.sendall(request)
        buf = bytearray()
        seen = set()
        while True:
            while b'\n' not in buf:
                if len(buf) > 1024 or time.monotonic() >= deadline:
                    return verified
                chunk = sock.recv(BLOCK_SIZE)
                if not chunk:
                    return verified
                buf += chunk
            cut = buf.index(b'\n')
            line = bytes(buf[:cut])
            del buf[:cut + 1]
            if line.strip() == b'MISS':
                return verified
            words = line.split()
            if len(words) != 3 or words[0] != b'DATA':
                return verified
            try:
                index = int(words[1])
                size = int(words[2])
            except ValueError:
                return verified
            if (index not in wanted or index in seen
                    or not 0 <= size <= BLOCK_SIZE):
                return verified
            seen.add(index)
            payload = bytearray()
            take = min(size, len(buf))
            payload += buf[:take]
            del buf[:take]
            while len(payload) < size:
                if time.monotonic() >= deadline:
                    return verified
                chunk = sock.recv(min(size - len(payload), BLOCK_SIZE))
                if not chunk:
                    return verified
                payload += chunk
            body = bytes(payload)
            if verify_block(artifact, index, body):
                verified[index] = body
            # A block of the wrong length or digest is consumed but
            # unauthenticated; parsing of the rest of the reply continues.
    except (OSError, ValueError):
        pass
    finally:
        try:
            sock.close()
        except OSError:
            pass
    return verified


def _fetch_from_mirrors(sidecar, name, artifact, missing):
    verified = {}
    for port in (sidecar.primary, sidecar.backup):
        still = [index for index in missing if index not in verified]
        if not still:
            break
        verified.update(_mirror_blocks(port, name, artifact, still))
    return verified


# ---------------------------------------------------------------- the sidecar


class Sidecar:
    """Verified block cache plus the mirrors that may refill it."""

    def __init__(self, artifacts, primary, backup, cache_blocks):
        self.artifacts = artifacts
        self.primary = primary
        self.backup = backup
        self.cache_blocks = cache_blocks
        self.lock = threading.Lock()
        self.published = {}            # name -> {index: verified bytes}

    # ------------------------------------------------------------- requests

    def warm(self, name, indices):
        """Publish a whole verified group atomically or answer an error."""
        artifact = self.artifacts[name]
        for index in indices:
            if index >= len(artifact['blocks']):
                raise ArtifactError('range')
        with self.lock:
            published = dict(self.published.get(name, {}))
        missing = [index for index in indices if index not in published]
        fetched = {}
        if missing:
            fetched = _fetch_from_mirrors(self, name, artifact, missing)
        with self.lock:
            current = self.published.get(name, {})
            need = [index for index in indices if index not in current]
            if any(index not in fetched for index in need):
                # Some still-missing block could not be verified anywhere.
                raise ArtifactError('unavailable')
            held = sum(len(blocks) for blocks in self.published.values())
            if held + len(need) > self.cache_blocks:
                raise ArtifactError('capacity')
            target = self.published.setdefault(name, {})
            for index in need:
                target[index] = fetched[index]
        return b'OK\n'

    def read(self, name, ranges, offline):
        artifact = self.artifacts[name]
        covered, total = _coverage(artifact, ranges)
        with self.lock:
            snapshot = dict(self.published.get(name, {}))
        if offline:
            if any(index not in snapshot for index in covered):
                raise ArtifactError('offline')
            blocks = snapshot
        else:
            missing = sorted(index for index in covered
                             if index not in snapshot)
            fetched = {}
            if missing:
                fetched = _fetch_from_mirrors(self, name, artifact, missing)
            blocks = dict(snapshot)
            blocks.update(fetched)
            with self.lock:
                newer = self.published.get(name, {})
                for index in covered:
                    if index not in blocks and index in newer:
                        blocks[index] = newer[index]
            if any(index not in blocks for index in covered):
                raise ArtifactError('unavailable')
        body = _assemble(blocks, ranges, total)
        del blocks
        return b'OK %d\n' % total, body


def _coverage(artifact, ranges):
    """Validate ranges; return the distinct blocks and the response length."""
    covered = set()
    total = 0
    for start, length in ranges:
        if length <= 0 or start + length > artifact['length']:
            raise ArtifactError('range')
        first = start // BLOCK_SIZE
        last = (start + length - 1) // BLOCK_SIZE
        covered.update(range(first, last + 1))
        total += length
    if len(covered) > MAX_ITEMS or total > MAX_RESPONSE:
        raise ArtifactError('range')
    return covered, total


def _assemble(blocks, ranges, total):
    body = bytearray()
    for start, length in ranges:
        position = start
        end = start + length
        while position < end:
            index = position // BLOCK_SIZE
            offset = position % BLOCK_SIZE
            take = min(BLOCK_SIZE - offset, end - position)
            body += blocks[index][offset:offset + take]
            position += take
    if len(body) != total:
        raise ArtifactError('range')
    return bytes(body)


# ------------------------------------------------------------ request parsing


def _parse_indices(token):
    parts = token.split(',')
    if not parts or len(parts) > MAX_ITEMS:
        raise ArtifactError('syntax')
    indices = []
    for part in parts:
        if not part.isascii() or not part.isdigit():
            raise ArtifactError('syntax')
        index = int(part)
        if index in indices:
            raise ArtifactError('syntax')
        indices.append(index)
    return indices


def _parse_ranges(token):
    parts = token.split(',')
    if not parts or len(parts) > MAX_ITEMS:
        raise ArtifactError('syntax')
    ranges = []
    for part in parts:
        if part.count(':') != 1:
            raise ArtifactError('syntax')
        start_text, length_text = part.split(':')
        if (not start_text.isascii() or not start_text.isdigit()
                or not length_text.isascii() or not length_text.isdigit()):
            raise ArtifactError('syntax')
        ranges.append((int(start_text), int(length_text)))
    return ranges


def _dispatch(sidecar, line):
    try:
        text = line.decode('ascii')
    except UnicodeDecodeError:
        raise ArtifactError('syntax')
    words = text.split()
    if not words:
        raise ArtifactError('syntax')
    if words[0] == 'WARM' and len(words) == 3:
        name, index_token = words[1], words[2]
        indices = _parse_indices(index_token)
        if name not in sidecar.artifacts:
            raise ArtifactError('artifact')
        return sidecar.warm(name, indices)
    if words[0] == 'READ' and len(words) == 4:
        mode, name, range_token = words[1], words[2], words[3]
        if mode not in ('OFFLINE', 'ONLINE'):
            raise ArtifactError('syntax')
        ranges = _parse_ranges(range_token)
        if name not in sidecar.artifacts:
            raise ArtifactError('artifact')
        header, body = sidecar.read(name, ranges, mode == 'OFFLINE')
        return header, body
    raise ArtifactError('syntax')


# -------------------------------------------------------------- client serving


def _read_request(connection):
    """Read one LF-terminated request of at most 512 bytes."""
    deadline = time.monotonic() + REQUEST_SECONDS
    buf = b''
    while True:
        cut = buf.find(b'\n')
        if cut != -1:
            return buf[:cut]
        if len(buf) >= MAX_REQUEST:
            raise ArtifactError('syntax')
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ArtifactError('syntax')
        connection.settimeout(remaining)
        try:
            chunk = connection.recv(MAX_REQUEST - len(buf))
        except socket.timeout:
            raise ArtifactError('syntax') from None
        except OSError:
            raise ArtifactError('syntax') from None
        if not chunk:
            raise ArtifactError('syntax')
        buf += chunk


def handle(state, connection):
    try:
        connection.settimeout(REQUEST_SECONDS)
        line = _read_request(connection)
        result = _dispatch(state, line)
    except ArtifactError as exc:
        _send(connection, b'ERR ' + exc.kind.encode('ascii') + b'\n')
        return
    if isinstance(result, tuple):
        header, body = result
    else:
        header, body = result, b''
    _send(connection, header)
    if body:
        _send(connection, body)


def _send(connection, data):
    try:
        connection.settimeout(REQUEST_SECONDS)
        connection.sendall(data)
    except OSError:
        pass


# ------------------------------------------------------------------ startup


def _parse_port(text):
    if not isinstance(text, str) or not text.isascii() or not text.isdigit():
        raise ManifestError('ports must be decimal integers')
    value = int(text)
    if not 1 <= value <= 65535:
        raise ManifestError('port out of range: %s' % text)
    return value


def _parse_cache(text):
    if not isinstance(text, str) or not text.isascii() or not text.isdigit():
        raise ManifestError('cache_blocks must be a decimal integer')
    value = int(text)
    if not 1 <= value <= MAX_CACHE_BLOCKS:
        raise ManifestError('cache_blocks must be 1..128')
    return value


def initialize(label, *args):
    if len(args) != 4:
        raise ManifestError('expected MANIFEST PRIMARY_PORT BACKUP_PORT '
                            'CACHE_BLOCKS')
    manifest_path, primary_text, backup_text, cache_text = args
    primary = _parse_port(primary_text)
    backup = _parse_port(backup_text)
    if primary == backup:
        raise ManifestError('primary and backup ports must differ')
    cache_blocks = _parse_cache(cache_text)
    artifacts = load_manifest(manifest_path)
    return Sidecar(artifacts, primary, backup, cache_blocks)


if __name__ == '__main__':
    run_managed(initialize, handle)
