"""Read path with an infinite, content-addressed block cache.

Readers never write to storage. They poll the manifest (a cheap ETag-
conditional HEAD), materialize the committed database image from blocks,
and open SQLite on the local snapshot. Because blocks are immutable and
content-addressed, the shared on-disk cache never expires: a block fetched
once is never fetched again, by any process sharing the cache directory.

Timepoints: storage is multiversion, so a reader can pin a container
timepoint (manifest version id) or a database timepoint (chain version);
historical images are materialized from the same immutable blocks.
"""

from __future__ import annotations

import hashlib
import os
import sqlite3
import tempfile
import threading

from .backends import NotFound
from .cache import BlockCache
from .engine import Container
from .manifest import resolve_blocks
from .placement import DEFAULT_DOMAIN


class Reader:
    def __init__(self, container: Container, db_name: str,
                 snapshot_dir: str):
        if container.cache is None:
            raise ValueError("Reader requires a Container with a cache")
        self.container = container
        self.db_name = db_name
        self.snapshot_dir = os.path.abspath(snapshot_dir)
        os.makedirs(self.snapshot_dir, exist_ok=True)
        self._lock = threading.Lock()
        self._version: int | None = None
        self._snapshot_path: str | None = None

    @property
    def snapshot_path(self) -> str | None:
        return self._snapshot_path

    def _snapshot_file(self, tag: str) -> str:
        return os.path.join(self.snapshot_dir, f"{self.db_name}.{tag}.sqlite")

    def poll(self, at_db_version: int | None = None,
             at_manifest_version: str | None = None,
             wal_tail: bool = True) -> bool:
        """Check for a new committed version; materialize it if so.

        Returns True if a new snapshot was materialized.

        wal_tail: also fold pending WAL entries (appended but not yet
        applied to the manifest by Container.apply_wal) onto the tip
        in-memory, so a fresh read sees writes the applier has not folded
        in yet. Read-only: no lease, no write. Timepoint reads
        (at_db_version / at_manifest_version) never apply the tail.
        """
        with self._lock:
            if at_manifest_version is not None:
                manifest = self.container.poll_at(at_manifest_version)
                return self._materialize_manifest(manifest, at_db_version)
            manifest = self.container.refresh_if_changed()
            entries = manifest.entries(self.db_name)
            if at_db_version is not None:
                entries = [db for db in entries if db.version <= at_db_version]
                if not entries:
                    raise KeyError(
                        f"no version of {self.db_name!r} at or before {at_db_version}")
            db = entries[-1] if entries else None
            pending = (self._wal_tail_pending()
                       if (wal_tail and at_db_version is None) else [])
            if not pending:
                if db is None:
                    raise KeyError(f"no such database: {self.db_name}")
                if db.version == self._version and self._snapshot_path:
                    return False
                blockids = resolve_blocks(manifest, db)
                domains = db.domains or None
                if domains is None and len(self.container.stores) > 1:
                    domains = self.container._domains_for_image(
                        manifest, self.db_name, db)
                target = self._snapshot_file(f"v{db.version}")
                if not os.path.exists(target):
                    self._materialize(target, blockids, domains)
                self._snapshot_path = target
                self._version = db.version
                return True
            # fold the WAL tail onto the tip in memory
            blockids, domains, version, last_seq = self._apply_wal_tail(
                manifest, db, pending)
            if version == self._version and self._snapshot_path:
                return False
            # the -w<seq> tag keeps this snapshot distinct from the committed
            # snapshot of the same version number (written after apply)
            target = self._snapshot_file(f"v{version}-w{last_seq}")
            if not os.path.exists(target):
                self._materialize(target, blockids, domains)
            self._snapshot_path = target
            self._version = version
            return True

    def _wal_tail_pending(self) -> list[dict]:
        """Pending WAL entries for this database (cheap list check first:
        one prefix LIST per poll; the manifest/entry reads happen only
        when a tail actually exists)."""
        from .wal import parse_wal_key
        prefix = f"_wal/{self.db_name}/"
        keys = [info.key for info in self.container.store.list(prefix=prefix)
                if parse_wal_key(info.key)]
        if not keys:
            return []
        return self.container.wal_pending(self.db_name)

    def _apply_wal_tail(self, manifest, db, pending):
        """Fold pending WAL entries onto the tip image, in memory.

        Returns (blockids, domains, effective_version, last_seq). A full
        entry replaces the block list (first write, or a non-delta write);
        a delta entry applies sparse overrides. Domains follow the same
        inheritance rule as the applier: override blocks take the entry's
        domain, unchanged blocks keep the parent's.
        """
        from .wal import wal_entry_blocks, wal_entry_overrides
        if db is None:
            blockids: list[bytes] = []
            domains: list[str] = []
            version = 0
        else:
            blockids = resolve_blocks(manifest, db)
            domains = db.domains or None
            if domains is None and len(self.container.stores) > 1:
                domains = self.container._domains_for_image(
                    manifest, self.db_name, db)
            if domains is None:
                domains = [DEFAULT_DOMAIN] * len(blockids)
            domains = list(domains)
            version = db.version
        last_seq = manifest.wal_seq
        for w in pending:
            version += 1
            last_seq = w["seq"]
            if w.get("full"):
                blockids = wal_entry_blocks(w, manifest.namesize)
                domains = (list(w.get("domains") or [])
                           or [DEFAULT_DOMAIN] * len(blockids))
            else:
                overrides = wal_entry_overrides(w, manifest.namesize)
                w_domains = w.get("domains") or []
                while len(blockids) < w["nblocks"]:
                    blockids.append(b"")
                    domains.append(DEFAULT_DOMAIN)
                for off, bid in overrides.items():
                    if 0 <= off < w["nblocks"]:
                        blockids[off] = bid
                        domains[off] = (w_domains[off]
                                        if off < len(w_domains)
                                        else DEFAULT_DOMAIN)
                blockids = blockids[:w["nblocks"]]
                domains = domains[:w["nblocks"]]
        return blockids, domains, version, last_seq

    def _materialize_manifest(self, manifest, at_db_version: int | None) -> bool:
        entries = manifest.entries(self.db_name)
        if not entries:
            raise KeyError(f"no such database: {self.db_name}")
        if at_db_version is not None:
            entries = [db for db in entries if db.version <= at_db_version]
            if not entries:
                raise KeyError(
                    f"no version of {self.db_name!r} at or before {at_db_version}")
        db = entries[-1]
        mtag = hashlib.sha256(
            (manifest.version_id or manifest.etag or "?").encode()).hexdigest()[:12]
        target = self._snapshot_file(f"m{mtag}-v{db.version}")
        blockids = resolve_blocks(manifest, db)
        domains = db.domains or None
        if domains is None and len(self.container.stores) > 1:
            domains = self.container._domains_for_image(
                manifest, self.db_name, db)
        if not os.path.exists(target):
            self._materialize(target, blockids, domains)
        self._snapshot_path = target
        self._version = db.version
        return True

    def _materialize(self, target: str, blockids: list[bytes],
                     domains: list[str] | None = None) -> None:
        fd, tmp = tempfile.mkstemp(dir=self.snapshot_dir, prefix=".snap-")
        try:
            with os.fdopen(fd, "wb") as out:
                for i, blockid in enumerate(blockids):
                    domain = domains[i] if domains else None
                    try:
                        out.write(self.container._read_block(blockid, domain)
                                  if domain
                                  else self.container._read_block(blockid))
                    except NotFound:
                        # Stale recorded domain (e.g. placement changed after
                        # the entry was written): fall back to scanning every
                        # domain, as in the original CBS cloud storage reader.
                        out.write(
                            self.container._read_blocks_routed_fallback(
                                [blockid]))
                out.flush()
                os.fsync(out.fileno())
            os.replace(tmp, target)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    def connect(self, poll: bool = True,
                at_db_version: int | None = None,
                at_manifest_version: str | None = None,
                wal_tail: bool = True) -> sqlite3.Connection:
        """Open a read-only SQLite connection on a snapshot.

        By default, poll for the newest committed version first (including
        the pending WAL tail; pass wal_tail=False to read committed state
        only). Pass at_db_version / at_manifest_version to read a timepoint.
        """
        if at_manifest_version is not None or at_db_version is not None:
            self.poll(at_db_version=at_db_version,
                      at_manifest_version=at_manifest_version)
        elif poll:
            self.poll(wal_tail=wal_tail)
        if self._snapshot_path is None:
            self.poll()
        path = self._snapshot_path
        if path is None or not os.path.exists(path):
            raise KeyError(f"no snapshot available for {self.db_name!r}")
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        conn.execute("PRAGMA query_only=ON")
        return conn

    def read_bytes(self, at_db_version: int | None = None,
                   at_manifest_version: str | None = None) -> bytes:
        """Return the committed database image (mostly from cache)."""
        return self.container.read_database_bytes(
            self.db_name,
            at_manifest_version=at_manifest_version,
            at_db_version=at_db_version)
