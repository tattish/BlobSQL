"""Content-addressed, never-expiring block cache.

Blocks are immutable (a block id commits to the block's exact bytes), so a
cached block is valid forever: there is no TTL, no revalidation, and no
invalidation on new commits. The cache is a plain directory of
``<blockid-hex>`` files, written atomically (temp file + rename) and verified
against the block id's content hash on read, so it is safe to share between
many processes on the same machine. Readers never write to blocks they did
not fetch themselves, so concurrent readers never conflict.
"""

from __future__ import annotations

import hashlib
import os
import tempfile
import threading


class CacheMiss(Exception):
    def __init__(self, blockid: bytes):
        super().__init__(f"block not in cache: {blockid.hex()}")
        self.blockid = blockid


class BlockCache:
    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        os.makedirs(self.root, exist_ok=True)
        self._locks: dict[str, threading.Lock] = {}
        self._locks_guard = threading.Lock()
        self.hits = 0
        self.misses = 0

    def _path(self, blockid: bytes) -> str:
        hexid = blockid.hex()
        return os.path.join(self.root, hexid[:2], hexid)

    def _lock(self, hexid: str) -> threading.Lock:
        with self._locks_guard:
            lock = self._locks.get(hexid)
            if lock is None:
                lock = threading.Lock()
                self._locks[hexid] = lock
            return lock

    def has(self, blockid: bytes) -> bool:
        return os.path.exists(self._path(blockid))

    def get(self, blockid: bytes) -> bytes:
        """Return cached block contents, verifying content hash.

        Raises CacheMiss if absent or corrupt (corrupt entries are removed).
        """
        path = self._path(blockid)
        try:
            with open(path, "rb") as f:
                data = f.read()
        except FileNotFoundError:
            self.misses += 1
            raise CacheMiss(blockid)
        if hashlib.md5(data).digest() != blockid[:16]:
            try:
                os.unlink(path)
            except OSError:
                pass
            self.misses += 1
            raise CacheMiss(blockid)
        self.hits += 1
        return data

    def put(self, blockid: bytes, data: bytes) -> None:
        """Store a block. Verifies the content hash before accepting."""
        if hashlib.md5(data).digest() != blockid[:16]:
            raise ValueError(f"block content does not match block id: {blockid.hex()}")
        hexid = blockid.hex()
        with self._lock(hexid):
            self._put_locked(blockid, data)

    def _put_locked(self, blockid: bytes, data: bytes) -> None:
        path = self._path(blockid)
        if os.path.exists(path):
            return
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    def get_or_fetch(self, blockid: bytes, fetch) -> bytes:
        """Return the block, calling fetch(blockid) -> bytes on a miss.

        Only one thread per process fetches a given block; other threads
        wait on the lock and then read the freshly written file.
        """
        try:
            return self.get(blockid)
        except CacheMiss:
            pass
        hexid = blockid.hex()
        with self._lock(hexid):
            try:
                return self.get(blockid)
            except CacheMiss:
                pass
            data = fetch(blockid)
            self._put_locked(blockid, data)
            return data

    def size(self) -> int:
        total = 0
        for dirpath, _dirs, files in os.walk(self.root):
            for fn in files:
                if not fn.startswith(".tmp-"):
                    total += os.path.getsize(os.path.join(dirpath, fn))
        return total

    def count(self) -> int:
        n = 0
        for _dirpath, _dirs, files in os.walk(self.root):
            n += sum(1 for fn in files if not fn.startswith(".tmp-"))
        return n
