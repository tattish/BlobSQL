"""Serverless write sessions.

A write session is designed to run inside an ephemeral compute unit (a
function invocation, a batch job, a CI step):

    lease (storage-native, TTL) -> local SQLite file -> upload new blocks
    -> atomic manifest commit (If-Match CAS) -> release lease

If the process dies at any point, the lease expires on its own and the
container is untouched (uploaded-but-uncommitted blocks become orphans and
are reclaimed by cleanup). Only the manifest PUT commits data, and it is a
single atomic object replace.

Two commit modes:

* full (default): the database's block list is replaced by the new image.
* delta: a new sparse layer is appended to the database's chain (CBS
  parent-delta block list). Only changed block offsets are recorded; the
  previous tip is untouched, so every historical version stays readable.
  Compaction (Container.compact_database) collapses chains back to a base.

Consistency is tunable (consistency=...):

* "eventual" (default): the session writes on top of the tip it last saw.
  Concurrent writers are allowed when they touch disjoint tablespaces: the
  session leases only the domains its tables own, and the delta commit
  fails with WriteConflict if another writer touched the same domains.
* "strong": after the manifest CAS commit, the session reads the manifest
  back from storage and blocks until its own commit is visible (and re-reads
  its own blocks from storage, bypassing the cache). This is read-your-writes:
  the writer never returns before its write is durable and visible to every
  subsequent poll. Higher latency, same atomicity.

Multi-account placement: with tablespaces assigned to storage accounts, the
session leases only the domains those tablespaces live on, uploads each
changed block to the domain owning it (placement from dbstat), and verifies
at commit time that no changed block belongs to a domain it does not hold
(a write that would cross tablespace boundaries - e.g. a schema change
moving pages, or a freelist reuse landing in a foreign tablespace - is
rejected instead of silently corrupting placement).

Phase 2 WAL mode (wal=True): the session takes NO lease and never touches
the manifest. It uploads its changed blocks (routed to their owning domains,
as above), then appends a WAL entry (create-if-absent PUT on
_wal/<db>/<seq:020d>-<writer>.json in the default domain) describing the
write: a full block list for the database's first write or a non-delta
write onto an existing database, sparse overrides for a delta write. The
entry is durable the moment it lands; a serverless applier
(Container.apply_wal) folds pending entries into the manifest in batches.
Concurrent WAL writers never conflict and never serialize on the manifest
CAS; they only race on seq allocation, which create-if-absent resolves.
Read-your-writes (consistency="strong") reads the entry back from storage
and verifies it. The session's committed_version is provisional:
base_version + 1 - the actual chain version is assigned when the applier
folds the entry in (entries are applied in seq order, so the final version
equals the writer's provisional number if no other writer appended in
between).
"""

from __future__ import annotations

import os
import sqlite3
import tempfile
import time
from contextlib import contextmanager

import hashlib

from .backends import NotFound, PreconditionFailed, StorageError
from .engine import (Container, LeaseError, WalBaseRejected, WriteConflict)
from .manifest import ManifestDb, ManifestError, blockid_to_hex, resolve_blocks
from .placement import (
    DEFAULT_DOMAIN,
    PlacementError,
    account_of_tablespace,
    domains_touched,
    table_footprints,
)


class WalSnapshotStale(Exception):
    """The WAL-mode session's effective-state snapshot went stale: another
    writer appended entries that the applier will fold in before ours, so
    our delta's parent is wrong. The caller should retry the whole session
    (the working copy is rebuilt from a fresh snapshot)."""


class WriteSession:
    def __init__(self, container: Container, db_name: str,
                 owner: str | None = None, lease_ttl: float = 300.0,
                 lease_wait: float = 60.0, delta: bool = False,
                 tables: list[str] | None = None,
                 consistency: str = "eventual", *,
                 wal: bool = False,
                 wal_self_apply_threshold: int = 0,
                 wal_fold_timeout: float = 30.0,
                 writer_id: str | None = None,
                 defer_lease: bool = False):
        """consistency: "eventual" (default), "strong" (read-your-writes:
        block after commit until the commit is visible to a fresh poll),
        or "folded" (full sync, WAL mode only: block after append until
        our entry is FOLDED into the manifest - success then implies the
        write is permanent, closing the append-to-fold silent-loss window).

        tables: restrict this session to the given tables. The session then
        leases only the domains those tables' tablespaces live on, so writers
        touching disjoint tables can commit concurrently.

        wal: Phase 2 mode. Instead of committing the manifest directly, the
        session appends a WAL entry (create-if-absent PUT, no CAS, no
        conflict) and returns immediately. A serverless applier
        (Container.apply_wal) folds WAL entries into the manifest in
        batches. Read-your-writes in WAL mode reads back the WAL entry.
        WAL sessions take NO lease (that is what allows concurrent writers).

        wal_self_apply_threshold: if > 0 and the WAL tail has at least this
        many pending entries after append, the session opportunistically
        runs one apply tick on exit. 0 = never self-apply.
        wal_fold_timeout: with consistency="folded", seconds to wait for
        our entry to be folded before failing with WriteConflict.

        defer_lease: do not take the write lease at __enter__; take it only
        inside commit(), for the commit critical section alone. The session
        snapshots the tip at __enter__ like any other, so overlapping
        transactions can coexist; if the tip has moved by commit time,
        commit raises WriteConflict instead of writing an image that would
        clobber the concurrent commit - the caller replays the transaction
        on a fresh snapshot (the wire frontend does this for explicit
        transactions, which cannot hold the lease for their whole lifetime
        without self-deadlocking clients that write on a second connection
        mid-transaction)."""
        if consistency not in ("eventual", "strong", "folded"):
            raise ValueError(f"unknown consistency: {consistency!r}")
        if consistency == "folded" and not wal:
            raise ValueError("consistency='folded' requires wal=True")
        self.container = container
        self.db_name = db_name
        self.owner = owner
        self.lease_ttl = lease_ttl
        self.lease_wait = lease_wait
        self.delta = delta
        self.tables = tables
        self.consistency = consistency
        self.wal = wal
        self.wal_self_apply_threshold = wal_self_apply_threshold
        self.wal_fold_timeout = wal_fold_timeout
        self.writer_id = writer_id
        self.defer_lease = defer_lease
        self.lease: dict | None = None
        self.base_version: int = 0
        self.workdir: str | None = None
        self.db_path: str | None = None
        self.committed = False
        self.committed_version: int | None = None
        self.wal_seq: int | None = None
        self._domains: list[str] = []
        self._block_map = None

    # -- lifecycle -----------------------------------------------------------

    def _lease_domains(self) -> list[str]:
        """Domains this session must lease: the domains of the tables it will
        touch (from routing), plus the default domain (schema page 1 and
        freelist always live there, and SQLite writes them on most schema or
        space-reorganizing changes).

        With large blocks (the default 4 MiB = 1024 pages), SQLite interleaves
        tables' pages, so a single block can contain pages of several tables;
        the block's domain is decided by page majority. A write to one table
        can therefore legitimately change a block whose majority-owner is
        another tablespace. The lease set is expanded to every domain that
        owns a block-majority in any block containing pages of tables NOT in
        this session (computed from the current tip image): those are the
        domains whose blocks a legitimate write may touch.

        The domain check at commit time (_check_domains) still rejects writes
        that change blocks of a tablespace the session's tables do not share
        pages with - i.e. a write that would cross a real placement boundary.
        """
        if not self.tables:
            return list(self.container.stores)
        domains = {DEFAULT_DOMAIN}
        manifest = self.container.manifest()
        for table in self.tables:
            account = self.container.account_of_table(table, manifest)
            domains.add(account)
        if len(self.container.stores) > 1:
            domains |= set(self._neighbor_domains(manifest))
        return sorted(domains)

    def _neighbor_domains(self, manifest) -> set[str]:
        """Accounts of tablespaces that share at least one block (by page
        majority) with a tablespace of this session's tables. Computed from
        the current tip image: a block is shared when it contains pages of
        both a session table and a foreign table."""
        c = self.container
        tip = manifest.tip(self.db_name)
        if tip is None:
            return set()
        blockids = resolve_blocks(manifest, tip)
        image = c._read_blocks_routed_fallback(blockids)
        tablespaces = c.tablespaces(manifest)
        my_tablespaces = {c.tablespace_of(t, manifest) for t in self.tables}

        # per-block tablespace histogram from dbstat pages
        import sqlite3
        fd, path = tempfile.mkstemp(prefix="blobsql-nbr-", suffix=".db")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(image)
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            try:
                page_size = conn.execute("PRAGMA page_size").fetchone()[0]
                pages_per_block = manifest.blocksize // page_size
                footprints = table_footprints(conn)
            finally:
                conn.close()
        finally:
            try:
                os.unlink(path)
            except OSError:
                pass

        ts_of_table = {t: c.tablespace_of(t, manifest)
                       for ts in tablespaces for t in ts.tables}
        # block -> set of tablespaces with pages in it
        block_ts: dict[int, set[str]] = {}
        for table, pages in footprints.items():
            ts = ts_of_table.get(table, DEFAULT_DOMAIN)
            for p in pages:
                b = (p - 1) // pages_per_block
                block_ts.setdefault(b, set()).add(ts)
        neighbors: set[str] = set()
        for b, tss in block_ts.items():
            if my_tablespaces & tss:
                for ts in tss - my_tablespaces - {DEFAULT_DOMAIN}:
                    neighbors.add(account_of_tablespace(tablespaces, ts))
        return neighbors

    def __enter__(self) -> "WriteSession":
        self._domains = self._lease_domains()
        if not self.wal:
            # Phase 1: lease the touched domains. Phase 2 (WAL) sessions
            # take no lease at all - they never commit the manifest, and a
            # lease would serialize every writer against the applier.
            # defer_lease sessions (explicit transactions) take the lease
            # only inside commit(), so overlapping transactions can
            # coexist instead of self-deadlocking on it.
            if not self.defer_lease:
                self._acquire_lease_blocking()
            self.workdir = tempfile.mkdtemp(prefix="blobsql-write-")
            self.db_path = os.path.join(self.workdir, "db.sqlite")
            self._prepare_working_copy()
            return self
        # Phase 2 (WAL): snapshot the effective state ONCE here (committed
        # tip + pending WAL tail, read atomically under the container lock
        # so no entry can land between the manifest read and the tail list).
        # The working copy and the commit's base both use this snapshot, so
        # a writer never observes a different state than it writes against -
        # concurrent WAL writers that started earlier are always included.
        self.workdir = tempfile.mkdtemp(prefix="blobsql-write-")
        self.db_path = os.path.join(self.workdir, "db.sqlite")
        self._wal_snapshot = self._snapshot_effective_state()
        self._prepare_working_copy()
        return self

    def _acquire_lease_blocking(self) -> None:
        """Take the write lease, retrying until lease_wait elapses."""
        deadline = time.monotonic() + self.lease_wait
        while True:
            try:
                self.lease = self.container.acquire_lease(
                    self.db_name, owner=self.owner, ttl=self.lease_ttl,
                    domains=self._domains)
                return
            except LeaseError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.5)

    def __exit__(self, exc_type, exc, tb) -> bool:
        try:
            if exc_type is None and not self.committed:
                # implicit commit on clean exit without explicit commit()
                self.commit()
        finally:
            self._cleanup(exc_type is None)
        return False

    def abort(self) -> None:
        """Roll back: release the lease and discard the working copy without
        committing. Use instead of relying on __exit__ when the caller wants
        an explicit rollback (e.g. a SQL ROLLBACK in a wire frontend)."""
        self._cleanup(clean=False)

    def _cleanup(self, clean: bool) -> None:
        if self.lease is not None:
            try:
                self.container.release_lease(self.db_name, self.lease)
            except Exception:
                pass
            self.lease = None
        # opportunistic self-apply: if the WAL tail has grown past the
        # threshold, fold it into the manifest now. The session holds no
        # lease in WAL mode, so apply_wal can take its own.
        if (clean and self.wal and self.committed
                and self.wal_self_apply_threshold > 0):
            try:
                pending = self.container.wal_pending(self.db_name)
                if len(pending) >= self.wal_self_apply_threshold:
                    self.container.apply_wal(self.db_name)
            except Exception:
                pass  # best effort: the next tick (cron/applier) catches up
        if self.workdir is not None:
            import shutil
            shutil.rmtree(self.workdir, ignore_errors=True)
            self.workdir = None

    def _snapshot_effective_state(self):
        """Atomically snapshot the effective state for a WAL-mode session:
        the committed tip plus the pending WAL tail folded in memory, read
        under the container lock so no WAL entry can land between the
        manifest fetch and the tail listing (which would make the working
        copy and the commit's base disagree).

        Returns (manifest, tip_entry_or_None, blockids, domains, version,
        pending). The materialized image is produced lazily by
        _prepare_working_copy from the same snapshot.
        """
        c = self.container
        with c._lock:
            manifest = c._fetch_manifest()
            # pending entries from the SAME manifest read as the tip, so the
            # snapshot's base (tip + tail) and its wal_seq stay consistent
            # (the staleness check compares against this wal_seq)
            pending = c._wal_pending_from(self.db_name, manifest)
            tip = manifest.tip(self.db_name)
            if not pending:
                if tip is None:
                    return manifest, None, [], [], 0, []
                blockids = resolve_blocks(manifest, tip)
                domains = tip.domains or None
                if domains is None and len(c.stores) > 1:
                    domains = c._domains_for_image(manifest, self.db_name, tip)
                if domains is None:
                    domains = [DEFAULT_DOMAIN] * len(blockids)
                return manifest, tip, blockids, list(domains), tip.version, []
            from .wal import wal_entry_blocks, wal_entry_overrides
            if tip is None:
                blockids: list[bytes] = []
                domains: list[str] = []
                version = 0
            else:
                blockids = resolve_blocks(manifest, tip)
                domains = tip.domains or None
                if domains is None and len(c.stores) > 1:
                    domains = c._domains_for_image(manifest, self.db_name, tip)
                if domains is None:
                    domains = [DEFAULT_DOMAIN] * len(blockids)
                domains = list(domains)
                version = tip.version
            for w in pending:
                version += 1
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
            base_entry = ManifestDb(dbid=0, name=self.db_name, version=version,
                                    blocks=list(blockids))
            base_entry.domains = list(domains)
            return manifest, base_entry, blockids, domains, version, pending

    def _prepare_working_copy(self) -> None:
        if self.wal:
            # Start from the effective state snapshotted in __enter__: the
            # committed tip plus the pending WAL tail folded in. Another WAL
            # writer may have appended writes the applier has not folded in
            # yet; without them our write would be based on a stale image
            # and clobber those changes when the applier replays our entry.
            _m, _tip, blockids, domains, _ver, _pending = self._wal_snapshot
            if not blockids:
                return  # no such database yet: sqlite3 creates a fresh file
            c = self.container
            out = bytearray()
            for bid, domain in zip(blockids, domains):
                if not bid:
                    raise ManifestError(
                        f"WAL tail for {self.db_name!r} leaves block gaps")
                try:
                    out += c._read_block(bid, domain)
                except NotFound:
                    out += c._read_blocks_routed_fallback([bid])
            with open(self.db_path, "wb") as f:
                f.write(bytes(out))
            return
        manifest = self.container.poll()
        db = manifest.tip(self.db_name)
        self.base_version = db.version if db is not None else 0
        if db is not None:
            # Start from the latest committed image so the session edits on
            # top of current state (blocks come from the infinite cache).
            data = self.container.read_database_bytes(self.db_name)
            with open(self.db_path, "wb") as f:
                f.write(data)
        # else: sqlite3 will create a fresh empty database file

    # -- mutation --------------------------------------------------------------

    def connect(self) -> sqlite3.Connection:
        """Open a read/write SQLite connection on the working copy."""
        conn = sqlite3.connect(self.db_path)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        return conn

    def _image_bytes(self) -> bytes:
        """Produce a clean, single-file database image of the working copy."""
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            conn.close()
        with open(self.db_path, "rb") as f:
            return f.read()

    # -- commit ----------------------------------------------------------------

    def _routed_upload(self, blocks, image, manifest) -> list[str]:
        """Upload blocks to the domain owning each block's tablespace.

        Returns the per-block domain list recorded on the manifest entry.
        In single-domain containers this is the plain upload (all default).
        """
        c = self.container
        if len(c.stores) == 1:
            c._upload_blocks(blocks)
            return [DEFAULT_DOMAIN] * len(blocks)
        block_map = c._block_map(image, manifest, self.db_name)
        tablespaces = c.tablespaces(manifest)
        by_domain: dict[str, list[tuple[bytes, bytes]]] = {}
        for i, (blockid, data) in enumerate(blocks):
            ts = block_map.domain_of(i)
            domain = (DEFAULT_DOMAIN if ts == DEFAULT_DOMAIN
                      else account_of_tablespace(tablespaces, ts))
            by_domain.setdefault(domain, []).append((blockid, data))
        for domain, d_blocks in by_domain.items():
            c._upload_blocks_to(d_blocks, c.store_for(domain))
        return [DEFAULT_DOMAIN if d == DEFAULT_DOMAIN
                else account_of_tablespace(tablespaces, d)
                for d in block_map.domain_of_block]

    def _check_domains(self, image, manifest, existing) -> None:
        """Verify the write does not touch domains outside the session's
        lease set (delta commits only). Full commits re-upload everything,
        so they are safe by construction once the lease covers all domains
        the write touched... which we verify here too)."""
        if len(self.container.stores) == 1:
            return
        base_image = None
        if existing is not None:
            base_blockids = resolve_blocks(manifest, existing)
            base_image = self.container._read_blocks_routed_fallback(
                base_blockids)
        block_map = self.container._block_map(image, manifest, self.db_name)
        old_content = (self.container._content_blocks(base_image)
                       if base_image is not None else [])
        new_content = self.container._content_blocks(image)
        touched_ts = domains_touched(block_map, old_content, new_content)
        # map touched tablespaces to the accounts they live on
        tablespaces = self.container.tablespaces(manifest)
        touched = {account_of_tablespace(tablespaces, ts)
                   if ts != DEFAULT_DOMAIN else DEFAULT_DOMAIN
                   for ts in touched_ts}
        # every touched domain must be in the session's lease set; the default
        # domain is always leased (schema/freelist live there)
        foreign = touched - set(self._domains)
        if foreign:
            raise WriteConflict(
                f"write to {self.db_name!r} touches tablespaces on domains "
                f"{sorted(foreign)} outside this session's lease "
                f"{sorted(self._domains)}; re-run with --tables covering "
                f"those tables (or no restriction)")

    def commit(self) -> int:
        """Commit the working copy; returns the new chain version.

        In WAL mode returns the provisional version (base_version + 1): the
        actual chain version is assigned when the applier folds the entry in.

        WAL mode may raise WalSnapshotStale: another writer appended entries
        the applier will fold in before ours, so our delta's parent is wrong.
        The caller should retry the whole session (open a new WriteSession,
        re-apply the changes, commit again). Full (non-delta) WAL writes are
        immune (they carry the complete image) and never raise this.

        defer_lease sessions take the lease only for the commit critical
        section and raise WriteConflict when the tip moved since the
        session's snapshot (see the class docstring); the lease is released
        by abort()/__exit__ on every path.
        """
        if self.committed:
            return self.committed_version
        if self.lease is None and not self.wal and not self.defer_lease:
            raise RuntimeError("session not started")
        if self.wal:
            return self._commit_wal()
        image = self._image_bytes()
        blocks = self.container._split(image)
        c = self.container
        manifest = c._fetch_manifest()
        if self.defer_lease:
            # The lease is taken only now, for the commit critical section.
            # If the tip moved since this session snapshotted it, refuse
            # with WriteConflict: writing this session's image would
            # clobber the concurrent commit, so the caller must replay the
            # transaction on a fresh snapshot instead.
            self._acquire_lease_blocking()
            manifest = c._fetch_manifest()
            tip = manifest.tip(self.db_name)
            if (tip.version if tip is not None else 0) != self.base_version:
                raise WriteConflict(
                    f"commit base moved for {self.db_name!r} "
                    f"(base {self.base_version}, tip "
                    f"{tip.version if tip is not None else 0})")
        attempts = 0
        domains: list[str] = []
        while True:
            attempts += 1
            existing = manifest.tip(self.db_name)
            # verify placement BEFORE uploading (fail fast, no orphan blocks)
            self._check_domains(image, manifest, existing)
            domains = self._routed_upload(blocks, image, manifest)
            blockids = [b for b, _ in blocks]
            if self.delta and existing is not None:
                # Compare content hashes (md5 prefixes), not random-suffixed
                # block ids: unchanged blocks are content-identical and must
                # be shared, not re-stored as new objects.
                base = resolve_blocks(manifest, existing)
                content_ids = self.container._content_blocks(image)
                overrides = {}
                for i, (cid, bid) in enumerate(zip(content_ids, blockids)):
                    if i >= len(base) or base[i][:16] != cid:
                        overrides[i] = bid
                new_version = existing.version + 1
                entry = manifest.add_delta(self.db_name, parentid=existing.dbid,
                                           nblocks=len(blockids),
                                           overrides=overrides,
                                           version=new_version)
                # Domains for unchanged blocks come from the PARENT entry
                # (those block ids live wherever the parent placed them);
                # only override blocks carry the domain from this write's
                # block map. This keeps the per-block domain list truthful
                # for every block id the chain actually resolves to.
                base_domains = existing.domains
                if (not base_domains
                        and len(self.container.stores) > 1):
                    base_domains = self.container._domains_for_image(
                        manifest, self.db_name, existing)
                if not base_domains:
                    base_domains = [DEFAULT_DOMAIN] * len(base)
                entry.domains = [
                    domains[i] if i in overrides
                    else (base_domains[i] if i < len(base_domains)
                          else DEFAULT_DOMAIN)
                    for i in range(len(blockids))]
            elif existing is not None:
                manifest.replace_blocks(existing, blockids)
                existing.domains = list(domains)
                new_version = existing.version
            else:
                db = manifest.add_database(self.db_name, blockids)
                db.domains = list(domains)
                new_version = db.version
            try:
                c._commit_manifest(manifest)
                break
            except PreconditionFailed:
                if self.defer_lease:
                    # We hold the lease and verified the tip, so this is a
                    # lease-expiry race; never retry the same image (it
                    # would clobber the concurrent commit) - let the caller
                    # replay the transaction instead.
                    raise WriteConflict(
                        f"commit race for {self.db_name!r}") from None
                if attempts > 50:
                    raise WriteConflict(
                        f"could not commit {self.db_name!r} after {attempts} attempts")
                time.sleep(0.1)
                manifest = c._fetch_manifest()
        self.committed = True
        self.committed_version = new_version
        if self.consistency == "strong":
            self._await_visibility(manifest, new_version)
        return new_version

    def _commit_wal(self) -> int:
        """WAL commit (Phase 2): upload blocks, append a WAL entry, done.

        No lease, no manifest CAS. The entry is durable immediately; the
        applier folds it into the manifest later. Returns the provisional
        chain version (effective_version + 1).

        The entry is computed against the EFFECTIVE state (committed tip +
        pending WAL tail), not just the committed tip: concurrent WAL
        writers' entries are not in the manifest yet, so a delta written
        against the bare tip would clobber their changes when the applier
        replays it. A full entry (first write, or non-delta write) always
        carries the complete effective image and is immune to this.
        """
        from .wal import new_writer_id
        c = self.container
        writer = self.writer_id or new_writer_id()
        # Snapshot staleness retry loop. The effective-state snapshot was
        # taken in __enter__; a concurrent writer may have appended entries
        # since (with seq numbers between our snapshot and our append). The
        # applier folds entries in seq order, so an entry based on a stale
        # snapshot would clobber those writes. We detect this after
        # appending (our seq is known, so we can check for entries with
        # seq < ours that we did not see) and retry the whole commit against
        # a fresh snapshot. Full (non-delta) entries carry the complete
        # image, so they are immune and never retry.
        for _attempt in range(50):
            image = self._image_bytes()
            blocks = self.container._split(image)
            manifest, existing, base_blockids, base_domains, base_version, \
                snap_pending = self._wal_snapshot
            # Entries are identified by (seq, writer) pairs, not just seqs:
            # two writers can hold entries at the same seq (a stale entry
            # that was not yet deleted, plus a fresh one). The staleness
            # check must compare pairs, not seq numbers.
            snap_pairs = {(w["seq"], w["writer"]) for w in snap_pending}
            snap_cutoff = manifest.wal_seq
            # verify placement BEFORE uploading (fail fast, no orphan blocks)
            self._check_domains(image, manifest, existing)
            domains = self._routed_upload(blocks, image, manifest)
            blockids = [b for b, _ in blocks]
            if base_version == 0 or not self.delta:
                # first write (no effective state yet), or a full (non-delta)
                # write onto an existing database: the entry carries the
                # complete image, so it is immune to snapshot staleness
                seq = self._wal_append_critical(
                    c, writer, base_version, len(blockids),
                    full=True, blocks=blockids, domains=domains,
                    snap_pairs=snap_pairs, snap_cutoff=snap_cutoff)
            else:
                # delta write: sparse overrides against the EFFECTIVE image.
                # Compare content hashes (md5 prefixes), not random-suffixed
                # block ids: unchanged blocks are content-identical and must
                # be shared, not re-stored as new objects.
                content_ids = self.container._content_blocks(image)
                overrides = {}
                for i, (cid, bid) in enumerate(zip(content_ids, blockids)):
                    if i >= len(base_blockids) or base_blockids[i][:16] != cid:
                        overrides[i] = bid
                # Domains for unchanged blocks come from the effective state
                # (those block ids live wherever they were placed); only
                # override blocks carry the domain from this write's map.
                if not base_domains:
                    base_domains = [DEFAULT_DOMAIN] * len(base_blockids)
                entry_domains = [
                    domains[i] if i in overrides
                    else (base_domains[i] if i < len(base_domains)
                          else DEFAULT_DOMAIN)
                    for i in range(len(blockids))]
                seq = self._wal_append_critical(
                    c, writer, base_version, len(blockids),
                    full=False, overrides=overrides, domains=entry_domains,
                    snap_pairs=snap_pairs, snap_cutoff=snap_cutoff)
            self.wal_seq = seq
            self.committed = True
            # provisional version: the applier assigns the real one in seq order
            self.committed_version = base_version + 1
            if self.consistency == "strong":
                self._await_wal_visibility(seq, writer)
            if self.consistency == "folded":
                self._await_wal_fold(seq, writer, self.wal_fold_timeout)
            return self.committed_version
        raise WriteConflict(
            f"could not commit WAL entry for {self.db_name!r} after 50 attempts")

    def _wal_append_critical(self, c, writer, base_version, nblocks, *,
                             full, blocks=None, overrides=None, domains=None,
                             snap_pairs=None, snap_cutoff=0) -> int:
        """Append our WAL entry and (for delta entries) run the staleness
        check as ONE critical section under the container lock.

        apply_wal holds the same lock for its whole run, so within this
        process the applier cannot fold our entry between our append and our
        check. Without that, an applier that folds our entry in that window
        makes the retract below a no-op (the entry is gone) and the caller's
        retry duplicates an already-durable write. Cross-process appliers do
        not share the lock; the ring-aware check still detects their folds,
        and the entry's base description lets the applier's consistency
        guard refuse stale-based folds.

        After the append we classify our own entry from the fresh manifest
        rings: in the applied ring the guard approved the fold, so the write
        is durable and correct - return success (retracting would be a no-op
        and the retry would duplicate it); in the skipped ring the guard
        rejected the base - retract and retry with a fresh snapshot.
        """
        from .wal import wal_key
        snap_pairs = snap_pairs or set()
        with c._lock:
            try:
                seq = c.wal_append(
                    self.db_name, base_version, nblocks, full=full,
                    blocks=blocks, overrides=overrides, domains=domains,
                    writer=writer, base_cutoff=snap_cutoff,
                    base_pending=sorted(snap_pairs))
            except WalBaseRejected:
                # tombstoned between our PUT and the post-PUT check
                raise WalSnapshotStale()
            fresh_pending, fresh_manifest = c.wal_pending_with_manifest(
                self.db_name)
            ring = fresh_manifest.wal_applied_set()
            skipped = fresh_manifest.wal_skipped_set()
            if (seq, writer) in ring:
                # folded by an applier in the append-to-check window; the
                # guard approved the fold, so the write is durable
                return seq
            if (seq, writer) in skipped:
                # tombstoned by the guard: the base is stale
                try:
                    c.store.delete(wal_key(self.db_name, seq))
                except NotFound:
                    pass
                raise WalSnapshotStale()
            if full:
                return seq
            # Staleness check. The applier folds entries in seq order.
            # Our delta's overrides are computed against the effective
            # state (tip + pending tail) from our snapshot. For the
            # applier to replay our entry correctly, the state it has
            # when it reaches our seq must equal our snapshot's state.
            # Entries are identified by (seq, writer) pairs: two writers
            # can hold entries at the same seq, and a stale entry may be
            # deleted and replaced by a different writer at the same seq
            # between our snapshot and our append. The check compares
            # against BOTH the currently pending entries and the
            # manifest's applied ring (entries the applier already
            # folded - folding is seq-ordered, so a folded entry below
            # our seq is part of the state at our seq). An entry is
            # accounted for in our base when it was pending at snapshot
            # time (we folded it into our base image) or already folded
            # into the tip we read (seq <= the snapshot's wal_seq):
            #   (a) every entry below our seq that exists now (pending)
            #       or was folded (ring) must be accounted for - otherwise
            #       the state at our seq contains a write our base does
            #       not, and our overrides would clobber it;
            #   (b) every (seq, writer) pair in our snapshot must still
            #       be pending OR folded (in the ring) - an entry that
            #       vanished without being folded was retracted by its
            #       writer's own stale retry, so our base includes a
            #       write that will NOT be present at our seq.
            # Without the ring, an applier that folds our snapshot's
            # entries (and possibly our own just-appended entry) between
            # our append and this check looks like mass retraction: we
            # would retract a write that is already durable and retry
            # it, duplicating it; and a conflicting entry folded before
            # our check would be missed entirely.
            # Violation of either makes our delta's parent wrong.
            # Delete our entry and raise: the caller retries the whole
            # session (re-snapshot, re-apply SQL, re-commit).
            fresh_pairs = {(w["seq"], w["writer"]) for w in fresh_pending}
            # (a) entries below our seq, pending or folded, that our
            #     snapshot neither saw pending nor had already folded
            below = {(s, w) for s, w in (fresh_pairs | ring) if s < seq}
            stale_a = any(s > snap_cutoff and (s, w) not in snap_pairs
                          for s, w in below)
            # (b) snapshot entries that vanished without being folded
            stale_b = any((s, w) not in ring
                          for s, w in snap_pairs - fresh_pairs)
            if stale_a or stale_b:
                try:
                    c.store.delete(wal_key(self.db_name, seq))
                except NotFound:
                    pass
                raise WalSnapshotStale()
            return seq

    def _await_wal_fold(self, seq: int, writer: str,
                        timeout: float = 30.0) -> None:
        """Full-sync mode (consistency="folded"): block until OUR entry is
        FOLDED into the manifest, then return success.

        This is the sound linearization point. The append-to-check protocol
        acks at append time, but the applier's consistency guard re-validates
        at FOLD time - so an entry the writer already acknowledged can still
        be tombstoned later (silent loss). A folded entry can never be
        tombstoned (tombstones only apply to pending entries; the fold is in
        the append-only chain), so success-after-fold closes the window:

        - own pair in the applied ring -> the guard approved the fold;
          the write is permanent. Return success.
        - own pair in the skipped ring -> the guard tombstoned us; the
          waiter SEES it (unlike the async ack) and gets a retryable
          WalSnapshotStale instead of silent loss.
        - seq <= wal_seq with the pair in neither ring -> processed but
          aged out of both bounded rings, or stranded: run one repair
          pass (apply_wal folds stranded entries guard-checked), then
          re-classify; if still ambiguous, fail rather than guess.
        - still pending at the deadline -> no applier made it in time;
          retract (safe: seq > wal_seq means definitely unprocessed) and
          fail with WriteConflict. A late fold after the timeout is the
          usual at-least-once duplicate risk, as with any crash window.

        Self-apply first so the common case folds our entry in one pass
        instead of waiting for the next background applier tick; lease
        contention just means another applier is running - poll instead.
        """
        from .wal import wal_key
        c = self.container
        try:
            c.apply_wal(self.db_name)
        except Exception:
            pass  # lease held by another applier, or nothing to do
        deadline = time.monotonic() + timeout
        polls = 0
        while True:
            manifest = c._fetch_manifest()
            if (seq, writer) in manifest.wal_applied_set():
                return
            if (seq, writer) in manifest.wal_skipped_set():
                try:
                    c.store.delete(wal_key(self.db_name, seq))
                except NotFound:
                    pass
                raise WalSnapshotStale(
                    f"WAL entry {seq} for {self.db_name!r} was tombstoned "
                    f"by the consistency guard before it could fold")
            if seq <= manifest.wal_seq:
                # processed (or stranded) but the pair aged out of both
                # bounded rings: one repair pass, then re-classify
                try:
                    c.apply_wal(self.db_name)
                except Exception:
                    pass
                manifest = c._fetch_manifest()
                if (seq, writer) in manifest.wal_applied_set():
                    return
                if (seq, writer) in manifest.wal_skipped_set():
                    try:
                        c.store.delete(wal_key(self.db_name, seq))
                    except NotFound:
                        pass
                    raise WalSnapshotStale(
                        f"WAL entry {seq} for {self.db_name!r} was "
                        f"tombstoned by the consistency guard")
                raise WriteConflict(
                    f"WAL entry {seq} for {self.db_name!r} aged out of the "
                    f"manifest rings before its fold could be confirmed")
            if time.monotonic() >= deadline:
                try:
                    c.store.delete(wal_key(self.db_name, seq))
                except NotFound:
                    pass
                raise WriteConflict(
                    f"WAL entry {seq} for {self.db_name!r} was not folded "
                    f"within {timeout}s (is an applier running?)")
            polls += 1
            if polls % 10 == 0:
                # periodic self-apply retry: the first attempt may have
                # lost the lease race while our entry was not yet appended
                try:
                    c.apply_wal(self.db_name)
                except Exception:
                    pass
            time.sleep(0.05)

    def _await_wal_visibility(self, seq: int, writer: str,
                              timeout: float = 30.0) -> None:
        """Strong consistency in WAL mode: read OUR WAL entry back from
        storage and verify it (the entry is durable the moment it lands;
        the applier folds it in later). Also re-reads our own changed
        blocks from storage, bypassing the cache."""
        from .wal import wal_key, parse_wal_entry
        c = self.container
        key = wal_key(self.db_name, seq)  # seq-only key (no writer id)
        deadline = time.monotonic() + timeout
        while True:
            try:
                data, _etag = c.store.get(key)
                entry = parse_wal_entry(data)
                if entry["seq"] == seq and entry["writer"] == writer:
                    break
            except NotFound:
                pass
            if time.monotonic() >= deadline:
                raise WriteConflict(
                    f"WAL entry {key} not visible after {timeout}s")
            time.sleep(0.05)
        # verify our own blocks are readable from storage (bypass cache);
        # the entry's domains list is per-block (length nblocks), so index
        # it by block OFFSET, not by position in the override dict
        if entry.get("full"):
            checks = list(enumerate(
                bytes.fromhex(h) for h in entry.get("blocks") or []))
        else:
            checks = [(int(off), bytes.fromhex(h)) for off, h in
                      (entry.get("overrides") or {}).items()]
        domains = entry.get("domains") or []
        for off, bid in checks:
            domain = domains[off] if off < len(domains) else DEFAULT_DOMAIN
            data, _etag = c.store_for(domain).get(blockid_to_hex(bid))
            if hashlib.md5(data).digest() != bid[:16]:
                raise StorageError(
                    f"block {bid.hex()} failed content verification after "
                    f"WAL append (domain {domain})")

    def _await_visibility(self, manifest, new_version: int,
                          timeout: float = 30.0) -> None:
        """Strong consistency: block until a fresh poll sees our commit.

        Re-reads the manifest from storage (no cached copy) and checks that
        the database's tip is at our version; then re-reads our own blocks
        from storage, bypassing the local cache, so the caller knows the
        bytes are durable on the storage accounts, not just in this process.
        """
        c = self.container
        deadline = time.monotonic() + timeout
        while True:
            fresh = c.poll()  # full GET, no ETag shortcut
            tip = fresh.tip(self.db_name)
            if tip is not None and tip.version >= new_version:
                break
            if time.monotonic() >= deadline:
                raise WriteConflict(
                    f"commit of {self.db_name!r} v{new_version} not visible "
                    f"after {timeout}s")
            time.sleep(0.05)
        # verify our own blocks are readable from storage (bypass cache)
        blockids = resolve_blocks(fresh, tip)
        domains = tip.domains or [DEFAULT_DOMAIN] * len(blockids)
        for bid, domain in zip(blockids, domains):
            data, _etag = c.store_for(domain).get(blockid_to_hex(bid))
            if hashlib.md5(data).digest() != bid[:16]:
                raise StorageError(
                    f"block {bid.hex()} failed content verification after "
                    f"commit (domain {domain})")

    def discard(self) -> None:
        self.committed = True  # suppress implicit commit in __exit__


@contextmanager
def write_session(container: Container, db_name: str, **kwargs):
    with WriteSession(container, db_name, **kwargs) as session:
        yield session
