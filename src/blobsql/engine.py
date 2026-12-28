"""Container engine: CBS-format databases on a multiversion blob store.

A container is a logical namespace over one or more storage accounts
("domains"): each domain is one bucket/directory on one backend (S3, Azure,
GCS, local - possibly of different types at the same time). The DEFAULT
domain holds the manifest, leases, and every block of the "default"
tablespace (schema page, freelist, unassigned tables). Other domains hold
the blocks of their assigned tablespaces (table -> tablespace -> account
placement, see placement.py).

Storage is write-only and multiversion on every domain:

* every manifest PUT creates a new immutable version; old versions remain
  readable, so a manifest version id is a stable container timepoint;
* every commit goes through compare-and-swap on the current manifest ETag,
  making manifest replacement atomic;
* a logical database may be a chain of entries: a full base plus sparse
  delta layers (CBS parent-delta block lists). Delta writes append a layer
  without rewriting history; compaction rewrites a chain into a fresh base
  at a chosen timepoint without touching blocks (they are content-addressed).

Routing: which domain holds a block is recorded in a small routing sidecar
object (.routing.json in the default domain), written once at container
creation (create-if-absent) and extended by tablespace-create. The routing
table is content-addressed per manifest commit: a manifest entry records the
routing object's version id, so timepoint reads resolve the routing that
was current at that time. Block reads route by that table; block writes go
to the domain owning the block's tablespace.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import threading
import time

from .backends import BlobStore, NotFound, PreconditionFailed, StorageError
from .cache import BlockCache, CacheMiss
from .wal import (
    parse_wal_key,
    parse_wal_entry,
    make_wal_entry,
    serialize_wal_entry,
    wal_key,
    new_writer_id,
    wal_entry_overrides,
    wal_entry_blocks,
)
from .manifest import (
    DEFAULT_BLOCKSIZE,
    MANIFEST_FILE,
    Manifest,
    ManifestDb,
    ManifestError,
    blockid_to_hex,
    hex_to_blockid,
    resolve_blocks,
)
from .placement import (
    DEFAULT_DOMAIN,
    Tablespace,
    account_of_tablespace,
    build_block_map,
    domains_touched,
    table_footprints,
    tablespace_of_table,
)

LEASE_PREFIX = ".leases/"
ROUTING_FILE = ".routing.json"
DEFAULT_LEASE_TTL = 300.0  # seconds


class WriteConflict(Exception):
    """Another writer committed (or holds the lease) since our last poll."""


class WalBaseRejected(WriteConflict):
    """The applier's consistency guard tombstoned our WAL entry: its base
    state no longer matches the fold position. The caller must re-snapshot
    and retry the whole write (writer.py translates this to
    WalSnapshotStale)."""


class LeaseError(Exception):
    pass


def make_blockid(data: bytes, namebytes: int) -> bytes:
    """Content-addressed block id: md5(content) || random suffix.

    Requires namebytes >= 24 for the md5 prefix (CBS block sharing rule).
    """
    if namebytes < 24:
        raise ValueError("content-addressed block ids require namesize >= 24")
    return hashlib.md5(data).digest() + secrets.token_bytes(namebytes - 16)


def _now() -> float:
    return time.time()


class Container:
    def __init__(self, store: BlobStore | dict[str, BlobStore],
                 cache: BlockCache | None = None,
                 name: str = "container"):
        """Create a container handle.

        store: a single BlobStore (one domain, named "default"), or a mapping
        of domain name -> BlobStore. The "default" domain always exists; it
        holds the manifest, leases, the routing sidecar, and the blocks of
        the "default" tablespace (schema page, freelist, unassigned tables).
        Additional domains hold the blocks of their assigned tablespaces.
        """
        if isinstance(store, BlobStore) or not hasattr(store, "keys"):
            # a single store object (BlobStore or compatible duck type)
            self.stores: dict[str, BlobStore] = {DEFAULT_DOMAIN: store}
        else:
            self.stores = dict(store)
            if DEFAULT_DOMAIN not in self.stores:
                raise ValueError(
                    f"stores mapping must include the {DEFAULT_DOMAIN!r} domain")
        self.store = self.stores[DEFAULT_DOMAIN]  # manifest/lease domain
        self.cache = cache
        self.name = name
        self._manifest: Manifest | None = None
        self._lock = threading.RLock()

    # -- domains / routing -----------------------------------------------------

    def domain_names(self) -> list[str]:
        return sorted(self.stores)

    def store_for(self, domain: str) -> BlobStore:
        try:
            return self.stores[domain]
        except KeyError:
            raise StorageError(f"unknown storage domain: {domain!r}") from None

    def _routing_key(self) -> str:
        return ROUTING_FILE

    def read_routing(self, manifest: Manifest | None = None) -> dict:
        """Read the routing sidecar pinned by the manifest.

        The sidecar is stored as an immutable, content-addressed object
        (.routing/<sha256>.json) in the default domain; the manifest records
        its version id. Falls back to the live object (single-domain
        containers have no sidecar at all).
        """
        manifest = manifest or self.manifest()
        if not manifest.routing_version_id:
            # single-domain container (created before routing existed or with
            # no extra domains): everything lives on default
            return {"domains": {}, "tablespaces": [], "version": 0}
        try:
            data, _etag = self.store.get(
                f".routing/{manifest.routing_version_id}.json")
        except NotFound:
            return {"domains": {}, "tablespaces": [], "version": 0}
        return json.loads(data)

    def _commit_routing(self, routing: dict) -> str:
        """Store a routing object (create-if-absent; content-addressed) and
        return its routing id (the content digest, also used as the object
        key suffix)."""
        data = json.dumps(routing, sort_keys=True).encode()
        import hashlib as _hl
        digest = _hl.sha256(data).hexdigest()
        key = f".routing/{digest}.json"
        try:
            self.store.put(key, data, if_none_match=True)
        except PreconditionFailed:
            pass  # already stored by a racing creator
        return digest

    def tablespaces(self, manifest: Manifest | None = None) -> list[Tablespace]:
        routing = self.read_routing(manifest)
        return [Tablespace(name=t["name"], tables=list(t["tables"]),
                           account=t["account"])
                for t in routing.get("tablespaces", [])]

    def create_tablespace(self, name: str, tables: list[str],
                          account: str) -> dict:
        """Assign tables to a tablespace on a storage account (domain).

        Records the assignment in the routing sidecar (one atomic manifest
        commit). Tables must exist in the databases of the container... in
        practice any table name is accepted; placement is enforced per
        database at write time (a write touching an unassigned-to-you domain
        fails). The account must be one of the container's domains.
        """
        if name == DEFAULT_DOMAIN:
            raise ManifestError("'default' is a reserved tablespace name")
        if account not in self.stores:
            raise ManifestError(
                f"unknown storage account {account!r}; "
                f"have domains {self.domain_names()}")
        with self._lock:
            manifest = self._fetch_manifest()
            while True:
                routing = self.read_routing(manifest)
                existing = {t["name"] for t in routing.get("tablespaces", [])}
                if name in existing:
                    raise ManifestError(f"tablespace already exists: {name}")
                # a table may live in only one tablespace
                assigned = {t for ts in routing.get("tablespaces", [])
                            for t in ts["tables"]}
                dupes = assigned & set(tables)
                if dupes:
                    raise ManifestError(
                        f"tables already assigned to another tablespace: "
                        f"{sorted(dupes)}")
                new_routing = {
                    "domains": routing.get("domains", {}),
                    "tablespaces": routing.get("tablespaces", []) + [
                        {"name": name, "tables": sorted(tables),
                         "account": account}],
                    "version": routing.get("version", 0) + 1,
                }
                new_routing["version_id"] = self._commit_routing(new_routing)
                manifest.routing_version_id = new_routing["version_id"]
                try:
                    self._commit_manifest(manifest)
                    return {"tablespace": name, "account": account,
                            "tables": sorted(tables),
                            "routing_version": new_routing["version"]}
                except PreconditionFailed:
                    manifest = self._fetch_manifest()

    def tablespace_of(self, table: str,
                      manifest: Manifest | None = None) -> str:
        for ts in self.tablespaces(manifest):
            if table in ts.tables:
                return ts.name
        return DEFAULT_DOMAIN

    def account_of_table(self, table: str,
                         manifest: Manifest | None = None) -> str:
        ts_name = self.tablespace_of(table, manifest)
        if ts_name == DEFAULT_DOMAIN:
            return DEFAULT_DOMAIN
        return account_of_tablespace(self.tablespaces(manifest), ts_name)

    def _block_map(self, db_image: bytes, manifest: Manifest,
                   db_name: str):
        """Build the block->domain map for a database image (uses dbstat on a
        temp copy of the image)."""
        import sqlite3
        import tempfile
        fd, path = tempfile.mkstemp(prefix="blobsql-map-", suffix=".db")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(db_image)
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            try:
                return build_block_map(conn, self.tablespaces(manifest),
                                       manifest.blocksize)
            finally:
                conn.close()
        finally:
            try:
                os.unlink(path)
            except OSError:
                pass

    # -- manifest ------------------------------------------------------------

    def _fetch_manifest(self, version_id: str | None = None) -> Manifest:
        try:
            data, etag = self.store.get(MANIFEST_FILE, version_id=version_id)
        except NotFound:
            raise ManifestError(
                f"container {self.name!r} has no manifest; create it first")
        info = self.store.head(MANIFEST_FILE, version_id=version_id)
        return Manifest.parse(data, etag=etag, version_id=info.version_id)

    def poll(self) -> Manifest:
        """Download the current manifest (replacing any cached copy)."""
        with self._lock:
            self._manifest = self._fetch_manifest()
            return self._manifest

    def poll_at(self, version_id: str) -> Manifest:
        """Download a specific historical manifest version (a container timepoint)."""
        return self._fetch_manifest(version_id=version_id)

    def manifest(self) -> Manifest:
        with self._lock:
            if self._manifest is None:
                self._manifest = self._fetch_manifest()
            return self._manifest

    def refresh_if_changed(self) -> Manifest:
        """Re-fetch the manifest only if the remote ETag changed."""
        with self._lock:
            try:
                info = self.store.head(MANIFEST_FILE)
            except NotFound:
                raise ManifestError(
                    f"container {self.name!r} has no manifest; create it first")
            if self._manifest is not None and self._manifest.etag == info.etag:
                return self._manifest
            return self.poll()

    def _commit_manifest(self, manifest: Manifest) -> Manifest:
        """Upload the manifest with If-Match CAS. On success, adopt the new
        ETag and version id (the new immutable version is the commit point)."""
        data = manifest.compose()
        result = self.store.put(MANIFEST_FILE, data, if_match=manifest.etag)
        manifest.etag = result.etag
        manifest.version_id = result.version_id
        self._manifest = manifest
        return manifest

    # -- lifecycle -----------------------------------------------------------

    def create(self, blocksize: int = DEFAULT_BLOCKSIZE,
               namesize: int = 32) -> None:
        """Create the container with an empty manifest.

        namesize 32 enables content-addressed block ids (md5 prefix), which
        gives dedup/block-sharing and makes the infinite cache sound.
        """
        manifest = Manifest(blocksize=blocksize, namesize=namesize)
        if len(self.stores) > 1:
            # multi-domain container: pin an (empty) routing sidecar so that
            # later tablespace assignments are content-addressed and timepoint
            # reads resolve the routing that was current at that time
            routing = {"domains": {d: True for d in self.domain_names()},
                       "tablespaces": [], "version": 0}
            manifest.routing_version_id = self._commit_routing(routing)
        data = manifest.compose()
        try:
            result = self.store.put(MANIFEST_FILE, data, if_none_match=True)
        except PreconditionFailed:
            raise ManifestError(f"container {self.name!r} already exists")
        manifest.etag = result.etag
        manifest.version_id = result.version_id
        self._manifest = manifest

    def list_databases(self) -> list[str]:
        return sorted({db.name for db in self.manifest().live_databases()})

    def upload_database(self, local_path: str, db_name: str) -> ManifestDb:
        """Upload a local SQLite file as a new database (serverless primitive).

        Blocks are routed to the domain owning their tablespace (placement
        from dbstat); the default domain gets schema/freelist/unassigned
        blocks.
        """
        with open(local_path, "rb") as f:
            data = f.read()
        blocks = self._split(data)
        self.upload_blocks_routed(blocks, data)
        with self._lock:
            manifest = self._fetch_manifest()
            while True:
                if manifest.entries(db_name):
                    raise ManifestError(f"database already exists: {db_name}")
                db = manifest.add_database(db_name, [b[0] for b in blocks])
                db.domains = list(getattr(self, "_last_upload_domains", []))
                try:
                    self._commit_manifest(manifest)
                    return db
                except PreconditionFailed:
                    manifest = self._fetch_manifest()

    def download_database(self, db_name: str, local_path: str) -> None:
        data = self.read_database_bytes(db_name)
        tmp = local_path + ".part"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, local_path)

    def copy_database(self, src_name: str, dst_name: str) -> ManifestDb:
        """Copy within the container, sharing all blocks (no data movement)."""
        with self._lock:
            manifest = self._fetch_manifest()
            while True:
                db = manifest.copy_database(src_name, dst_name)
                try:
                    self._commit_manifest(manifest)
                    return db
                except PreconditionFailed:
                    manifest = self._fetch_manifest()

    def delete_database(self, db_name: str) -> list[bytes]:
        """Mark a logical database (whole chain) deleted.

        Returns the blocks that became unreferenced; they are queued on the
        manifest delete-list for cleanup().
        """
        with self._lock:
            manifest = self._fetch_manifest()
            while True:
                entries = manifest.entries(db_name)
                if not entries:
                    raise ManifestError(f"no such database: {db_name}")
                before = manifest.all_blockids()
                for db in entries:
                    db.deleted = True
                    db.blocks = []
                    db.overrides = {}
                    db.version += 1
                after = manifest.all_blockids()
                for b in before - after:
                    manifest.add_to_delete_list([b], int(_now()))
                try:
                    self._commit_manifest(manifest)
                    return sorted(before - after)
                except PreconditionFailed:
                    manifest = self._fetch_manifest()

    # -- write-ahead log (Phase 2 batched commits) -----------------------------

    def wal_append(self, db_name: str, base_version: int, nblocks: int,
                   *,
                   full: bool = False,
                   blocks: list[bytes] | None = None,
                   overrides: dict[int, bytes] | None = None,
                   domains: list[str] | None = None,
                   writer: str | None = None,
                   base_cutoff: int | None = None,
                   base_pending: list | None = None) -> int:
        """Append a WAL entry for db_name (Phase 2). Returns the assigned seq.

        The WAL key is ``_wal/<db>/<seq:020d>.json`` — the seq is the only
        variable part. Create-if-absent (If-None-Match: *) on this key is an
        atomic seq allocation: only one writer (across all processes) can
        claim a given seq; the loser gets PreconditionFailed and retries with
        seq+1. The writer id lives inside the entry JSON, not in the key.

        `seq` is allocated as max(wal_seq, max listed seq) + 1 from a FRESH
        manifest (bypassing the cache); the create-if-absent PUT resolves the
        concurrent-scan race (two processes both compute the same seq —
        exactly one wins).

        base_cutoff / base_pending record the writer's base state in the
        entry so the applier's consistency guard can verify it at fold time.

        Post-PUT verification: between our list scan and our PUT, an applier
        may have committed wal_seq >= our seq. Our entry would then be
        stranded at seq <= wal_seq, invisible to readers. So after the PUT we
        re-fetch the manifest and check the rings: if our (seq, writer) is in
        the skipped ring, the guard tombstoned our entry (stale base) - we
        delete it and raise WalBaseRejected so the caller re-snapshots; if
        wal_seq >= our seq and our pair is in NEITHER ring, our entry was
        stranded - we delete it and re-append with a fresh seq. The write is
        never lost; at worst it is applied late or retried.
        """
        writer = writer or new_writer_id()
        entry_template = make_wal_entry(
            0, writer, base_version, nblocks,
            full=full, blocks=blocks, overrides=overrides, domains=domains,
            base_cutoff=base_cutoff, base_pending=base_pending)
        with self._lock:
            for _attempt in range(50):
                manifest = self._fetch_manifest()
                # find the next free seq: max(wal_seq, max listed seq) + 1
                seq = manifest.wal_seq + 1
                prefix = f"_wal/{db_name}/"
                for info in self.store.list(prefix=prefix):
                    parsed = parse_wal_key(info.key)
                    if parsed and parsed[0] >= seq:
                        seq = parsed[0] + 1
                entry_template["seq"] = seq
                # key is seq-only (no writer id): create-if-absent is atomic
                # seq allocation across processes
                key = wal_key(db_name, seq)
                try:
                    self.store.put(key, serialize_wal_entry(entry_template),
                                   if_none_match=True)
                except PreconditionFailed:
                    continue  # another writer took this seq; retry
                fresh = self._fetch_manifest()
                if (seq, writer) in fresh.wal_skipped_set():
                    # the guard tombstoned our entry: the base is stale,
                    # re-appending with the same base would loop forever
                    try:
                        self.store.delete(key)
                    except NotFound:
                        pass
                    raise WalBaseRejected(
                        f"WAL entry {seq} for {db_name!r} was rejected by "
                        "the applier's consistency guard (stale base)")
                if (fresh.wal_seq >= seq
                        and (seq, writer) not in fresh.wal_applied_set()):
                    # stranded below wal_seq: remove and re-append higher
                    try:
                        self.store.delete(key)
                    except NotFound:
                        pass
                    continue
                return seq
            raise WriteConflict(
                f"could not allocate WAL seq for {db_name!r} after 50 attempts")

    def wal_pending(self, db_name: str) -> list[dict]:
        """List pending (unapplied) WAL entries for db_name, in seq order.

        Pending = entries not yet folded into the manifest: seq > wal_seq,
        or seq <= wal_seq but absent from the applied ring (stranded by a
        racing applier - the next apply tick repairs them). Each returned
        dict carries the parsed entry plus its `key` and `seq`.
        """
        # fresh manifest: a cached copy could carry a stale wal_seq and make
        # the caller re-apply (or double-count) entries already folded in
        return self._wal_pending_from(db_name, self._fetch_manifest())

    def wal_pending_with_manifest(self, db_name: str) -> tuple[list[dict], Manifest]:
        """wal_pending plus the fresh manifest it was computed from.

        The WAL staleness check (WriteSession._commit_wal) needs the applied
        ring from the SAME manifest read as the pending list, to distinguish
        a folded entry (harmless: folding is seq-ordered, so the state at
        our seq still contains it) from a retracted one (deleted by its
        writer's own stale retry - it invalidates our delta's base).
        """
        manifest = self._fetch_manifest()
        return self._wal_pending_from(db_name, manifest), manifest

    def _wal_pending_from(self, db_name: str, manifest) -> list[dict]:
        cutoff = manifest.wal_seq
        applied = manifest.wal_applied_set()
        skipped = manifest.wal_skipped_set()
        pending: list[tuple[int, str, dict]] = []
        prefix = f"_wal/{db_name}/"
        for info in self.store.list(prefix=prefix):
            parsed = parse_wal_key(info.key)
            if parsed is None:
                continue
            seq, _key_writer = parsed  # writer comes from the entry JSON
            try:
                data, _etag = self.store.get(info.key)
            except NotFound:
                # entry vanished between list and get: a concurrent writer
                # detected staleness and deleted it (WalSnapshotStale retry),
                # or the applier GC'd it. Either way it is not pending.
                continue
            entry = parse_wal_entry(data)
            writer = entry.get("writer", "")
            if (seq, writer) in applied:
                continue  # applied (still inside the ring): done
            if (seq, writer) in skipped:
                continue  # tombstoned by the consistency guard: never folds,
                # and readers/writers must not see it
            if seq <= cutoff:
                continue  # applied and aged out of the ring: done
            pending.append((seq, info.key, entry))
        pending.sort(key=lambda t: t[0])
        # With seq-only keys, each seq maps to exactly one entry (create-if-
        # absent guarantees uniqueness). No dedup needed, but we keep the
        # sort for deterministic ordering.
        return [{"seq": s, "key": k, **e} for s, k, e in pending]

    def _wal_guard_ok(self, w: dict, seq: int, version: int,
                      evidence: set) -> bool:
        """Consistency guard: may the applier fold WAL entry w (at `seq`)
        when the fold position is `version` (the chain version the entry
        would extend) and `evidence` is the set of (seq, writer) pairs
        verifiably folded so far - the applied ring, the WAL fold
        provenance recorded on live chain entries (ManifestDb.wal_seq /
        wal_writer), and this pass's folds below seq?

        Entries carrying the base description (base_version / base_cutoff /
        base_pending, written by current writers) fold only when the state
        at their seq still equals the writer's base state:

        * (a) position: `version` must equal the entry's base_version -
          catches count-level drift (extra or missing folds below seq,
          including stranded repairs). The version counter is exact and
          unbounded, so (a) never ages out.
        * (b) members: every base_pending pair must be in `evidence` -
          catches retracted base entries and same-seq replacement, which
          (a) cannot see (they preserve the fold count). Chain provenance
          makes this check exact for the whole live chain, so folds that
          aged out of the bounded applied ring no longer cause false
          rejections (the ring-aging silent-loss bug).

        The old check (c) (no extras folded in (base_cutoff, seq) outside
        base_pending) is dropped as redundant: with complete evidence,
        every (c) rejection implies an (a) or (b) rejection - an extra fold
        either raises the count above base_version (caught by (a)) or
        compensates a missing base pair (caught by (b)).

        Legacy entries without base_pending fold unguarded (backward
        compatibility during rolling upgrades). Evidence horizon: chain
        provenance lives on live chain entries, so compaction (which
        retires old entries) shrinks the verifiable horizon - base pairs
        referencing retired folds become unverifiable and are rejected
        (safe direction: the writer retries with a fresh snapshot).
        """
        if "base_pending" not in w:
            return True  # legacy entry: fold unguarded
        if version != w.get("base_version", 0):
            return False  # (a) position drift
        base_pending = {(int(s), str(wr))
                        for s, wr in (w.get("base_pending") or [])}
        if not base_pending <= evidence:
            return False  # (b) a base entry was retracted or replaced
        return True

    def apply_wal(self, db_name: str, *,
                  max_entries: int = 1000,
                  lease_ttl: float = DEFAULT_LEASE_TTL) -> dict:
        """Serverless applier: fold pending WAL entries into the manifest.

        Ephemeral, lease-holding job - safe to invoke from a function, cron,
        or another writer (opportunistic self-apply). One manifest CAS commit
        applies all pending entries and advances manifest.wal_seq atomically.

        Returns a summary dict. If another applier won the lease/CAS, the
        loser re-reads and finds fewer (or zero) pending entries.

        Crash/race safety:

        * the manifest CAS makes entries + wal_seq + applied-ring atomic, so
          a crash at any point leaves the manifest at the last committed
          state; the next tick re-reads it;
        * the batch extends across seq ties (two concurrent appenders can
          pick the same seq from a stale manifest read) and repairs stranded
          entries (seq <= wal_seq but not in the ring): every listed entry
          not in the ring is folded in, so no write is ever stranded;
        * every applied (seq, writer) goes into the applied ring (bounded to
          the newest 1024), so a racing appender can verify after its PUT
          that its entry landed, and distinguish that from a stranded one;
        * consistency-based folding: entries carrying their base description
          (base_version / base_cutoff / base_pending) are folded only when
          the state at their seq still equals the writer's base (see
          _wal_guard_ok). A entry that fails the guard is tombstoned into
          the wal_skipped ring in the same CAS commit - never folded, and
          filtered out of wal_pending so readers and writers never see it;
          the writer detects the tombstone and retries with a fresh
          snapshot. This closes the cross-process append-to-check window:
          an external applier can no longer fold a stale-based entry, and a
          folded entry is always guard-approved, so a writer whose entry
          landed in the applied ring can return success safely;
        * applied entries are deleted eagerly (best effort, after the
          commit): an appender whose post-PUT check fires finds its entry
          already gone - it checks the ring, sees it was applied, and
          returns normally. cleanup() still reclaims entries that survive
          (e.g. applier crashed between commit and GC).
        """
        with self._lock:
            lease = self.acquire_lease(db_name, owner=f"apply:{os.getpid()}",
                                       ttl=lease_ttl,
                                       domains=list(self.stores))
            try:
                attempts = 0
                while True:
                    attempts += 1
                    # fresh manifest each round: wal_seq may have advanced
                    # (another applier) between rounds
                    manifest = self._fetch_manifest()
                    cutoff = manifest.wal_seq
                    applied_ring = manifest.wal_applied_set()
                    skipped_ring = manifest.wal_skipped_set()
                    # Guard evidence: pairs verifiably folded so far - the
                    # applied ring plus the WAL fold provenance recorded on
                    # live chain entries (survives ring aging; see
                    # _wal_guard_ok). This pass's folds are added below.
                    evidence = set(applied_ring)
                    evidence |= {(db.wal_seq, db.wal_writer)
                                 for db in manifest.entries(db_name)
                                 if db.wal_seq is not None}
                    # all listed entries needing a fold: seq > wal_seq, plus
                    # stranded ones (seq <= wal_seq but not in the ring).
                    # With seq-only keys, each seq maps to exactly one entry
                    # (create-if-absent guarantees uniqueness), so there are
                    # no duplicate seqs to dedup.
                    todo: list[tuple[int, str, dict | None]] = []
                    prefix = f"_wal/{db_name}/"
                    for info in self.store.list(prefix=prefix):
                        parsed = parse_wal_key(info.key)
                        if parsed is None:
                            continue
                        seq, _key_writer = parsed
                        try:
                            data, _etag = self.store.get(info.key)
                        except NotFound:
                            # entry vanished between list and get (stale
                            # writer deleted it, or GC raced us): skip it
                            continue
                        entry = parse_wal_entry(data)
                        writer = entry.get("writer", "")
                        if (seq, writer) in applied_ring:
                            continue  # applied (still inside the ring)
                        if (seq, writer) in skipped_ring:
                            continue  # tombstoned by the guard: never folds
                        if seq <= cutoff:
                            # stranded: a racing applier committed past this
                            # seq without folding it in, or the writer
                            # deleted it after a WalSnapshotStale retry.
                            # If the entry is still on storage (not deleted
                            # by the writer), it contains a real write that
                            # was never folded in - fold it in now.
                            todo.append((seq, info.key, entry))
                            continue
                        todo.append((seq, info.key, entry))
                    if not todo:
                        return {"applied": 0, "wal_seq": cutoff, "skipped": 0,
                                "skipped_total": manifest.wal_skipped_total,
                                "reason": "nothing pending"}
                    todo.sort(key=lambda t: t[0])
                    batch = todo[:max_entries]
                    entries = manifest.entries(db_name)
                    tip = entries[-1] if entries else None
                    version = tip.version if tip else 0
                    parentid = tip.dbid if tip else 0
                    applied = 0
                    rejected = 0
                    last_seq = cutoff
                    new_ring = list(manifest.wal_applied)
                    new_skipped = list(manifest.wal_skipped)
                    # effective image: committed tip blocks + pending tail
                    # folded in memory. Writers compute their entries
                    # against the effective state, so a delta's overrides
                    # must be rebased onto the tip's image (which may lag
                    # the effective image if earlier entries in this batch
                    # have not been applied yet - but we apply in seq
                    # order, so `tip` always IS the effective parent).
                    eff_blocks: list[bytes] = (
                        resolve_blocks(manifest, tip) if tip else [])
                    eff_domains: list[str] = (
                        list(tip.domains) if (tip and tip.domains)
                        else ([DEFAULT_DOMAIN] * len(eff_blocks)
                              if tip else []))
                    for seq, key, w in batch:
                        # writer id comes from the entry JSON (not the key)
                        writer = w.get("writer", "")
                        last_seq = max(last_seq, seq)
                        if not self._wal_guard_ok(w, seq, version,
                                                  evidence):
                            # consistency guard: the state at this seq no
                            # longer matches the writer's base. Tombstone
                            # instead of folding - a stale-based fold would
                            # clobber concurrent writes. The writer detects
                            # the tombstone and retries with a fresh snapshot.
                            new_skipped.append((seq, writer))
                            skipped_ring.add((seq, writer))
                            rejected += 1
                            continue
                        version += 1
                        if w.get("full") and tip is None:
                            blocks = wal_entry_blocks(w, manifest.namesize)
                            db = manifest.add_database(db_name, blocks)
                            db.domains = list(w.get("domains") or [])
                            parentid = db.dbid
                            tip = db
                            eff_blocks = list(blocks)
                            eff_domains = list(db.domains)
                        elif w.get("full"):
                            # full entry onto an existing database: the
                            # writer's image IS the new complete state
                            # (same as a Phase 1 full commit). Record it as
                            # a sparse layer against the current tip so the
                            # chain stays append-only; unchanged blocks are
                            # shared via content-hash comparison.
                            blocks = wal_entry_blocks(w, manifest.namesize)
                            w_domains0 = list(w.get("domains") or [])
                            overrides = {
                                i: b for i, b in enumerate(blocks)
                                if (i >= len(eff_blocks)
                                    or eff_blocks[i][:16] != b[:16])
                            }
                            entry = manifest.add_delta(
                                db_name, parentid=parentid,
                                nblocks=len(blocks),
                                overrides=overrides, version=version)
                            entry.domains = [
                                (w_domains0[i] if i < len(w_domains0)
                                 else DEFAULT_DOMAIN)
                                if i in overrides
                                else (eff_domains[i]
                                      if i < len(eff_domains)
                                      else DEFAULT_DOMAIN)
                                for i in range(len(blocks))]
                            parentid = entry.dbid
                            tip = entry
                            eff_blocks = list(blocks)
                            eff_domains = list(entry.domains)
                        else:
                            overrides = wal_entry_overrides(w, manifest.namesize)
                            entry = manifest.add_delta(
                                db_name, parentid=parentid,
                                nblocks=w["nblocks"],
                                overrides=overrides, version=version)
                            # Domains for unchanged blocks must come from
                            # the ACTUAL parent (the writer computed them
                            # against the effective state it saw; after
                            # concurrent applies the parent may differ).
                            base_domains = eff_domains
                            if not base_domains and len(self.stores) > 1:
                                base_domains = self._domains_for_image(
                                    manifest, db_name, tip) if tip else []
                            if not base_domains:
                                base_domains = [DEFAULT_DOMAIN] * len(
                                    eff_blocks)
                            w_domains = w.get("domains") or []
                            entry.domains = [
                                (w_domains[i] if i < len(w_domains)
                                 else DEFAULT_DOMAIN)
                                if i in overrides
                                else (base_domains[i]
                                      if i < len(base_domains)
                                      else DEFAULT_DOMAIN)
                                for i in range(w["nblocks"])]
                            # update the effective image with this entry
                            while len(eff_blocks) < w["nblocks"]:
                                eff_blocks.append(b"")
                                eff_domains.append(DEFAULT_DOMAIN)
                            for off, bid in overrides.items():
                                if 0 <= off < w["nblocks"]:
                                    eff_blocks[off] = bid
                                    eff_domains[off] = (
                                        w_domains[off]
                                        if off < len(w_domains)
                                        else DEFAULT_DOMAIN)
                            eff_blocks = eff_blocks[:w["nblocks"]]
                            eff_domains = eff_domains[:w["nblocks"]]
                            parentid = entry.dbid
                            tip = entry
                        # record WAL fold provenance on the new chain entry:
                        # positive guard evidence that survives ring aging
                        tip.wal_seq = seq
                        tip.wal_writer = writer
                        new_ring.append((seq, writer))
                        evidence.add((seq, writer))
                        applied += 1
                    manifest.wal_seq = last_seq
                    manifest.wal_applied = new_ring[-1024:]
                    manifest.wal_skipped = new_skipped[-1024:]
                    manifest.wal_skipped_total += rejected
                    try:
                        self._commit_manifest(manifest)
                        break
                    except PreconditionFailed:
                        if attempts > 50:
                            raise WriteConflict(
                                f"could not apply WAL for {db_name!r} "
                                f"after {attempts} attempts")
                # best-effort GC of the entries we just applied
                gc = 0
                for seq, key, _w in batch:
                    try:
                        self.store.delete(key)
                        gc += 1
                    except NotFound:
                        gc += 1
                    except Exception:
                        pass
                return {"applied": applied, "wal_seq": last_seq,
                        "skipped": rejected, "gc_wal_entries": gc,
                        "skipped_total": manifest.wal_skipped_total}
            finally:
                try:
                    self.release_lease(db_name, lease)
                except Exception:
                    pass

    def wal_tail(self, db_name: str) -> list[dict]:
        """Read the WAL tail (pending entries) for freshness. Read-only."""
        return self.wal_pending(db_name)

    # -- block IO ------------------------------------------------------------

    def _split(self, data: bytes) -> list[tuple[bytes, bytes]]:
        """Split a database image into (blockid, blockdata) pairs."""
        manifest = self.manifest()
        bs = manifest.blocksize
        blocks = []
        for off in range(0, len(data), bs):
            chunk = data[off: off + bs]
            blocks.append((make_blockid(chunk, manifest.namesize), chunk))
        return blocks

    def _upload_blocks(self, blocks: list[tuple[bytes, bytes]]) -> None:
        """Upload blocks to the default domain (single-domain containers)."""
        self._upload_blocks_to(blocks, self.store)

    def _upload_blocks_to(self, blocks: list[tuple[bytes, bytes]],
                          store: BlobStore) -> None:
        for blockid, data in blocks:
            key = blockid_to_hex(blockid)
            try:
                store.head(key)
            except NotFound:
                store.put(key, data)
            if self.cache is not None:
                self.cache.put(blockid, data)

    def upload_blocks_routed(self, blocks: list[tuple[bytes, bytes]],
                             db_image: bytes,
                             manifest: Manifest | None = None) -> dict[str, int]:
        """Upload blocks, routing each to the domain owning its tablespace.

        Returns {domain: blocks_uploaded}. The block map is built from the
        image via dbstat and the manifest's routing table.
        """
        manifest = manifest or self.manifest()
        if len(self.stores) == 1:
            self._upload_blocks(blocks)
            return {DEFAULT_DOMAIN: len(blocks)}
        block_map = self._block_map(db_image, manifest, "")
        tablespaces = self.tablespaces(manifest)
        by_domain: dict[str, list[tuple[bytes, bytes]]] = {}
        domains: list[str] = []
        for i, (blockid, data) in enumerate(blocks):
            ts = block_map.domain_of(i)
            domain = (DEFAULT_DOMAIN if ts == DEFAULT_DOMAIN
                      else account_of_tablespace(tablespaces, ts))
            domains.append(domain)
            by_domain.setdefault(domain, []).append((blockid, data))
        counts: dict[str, int] = {}
        for domain, d_blocks in by_domain.items():
            self._upload_blocks_to(d_blocks, self.store_for(domain))
            counts[domain] = len(d_blocks)
        # attach the per-block domains to the manifest entry created by the
        # caller is not possible here; return counts and stash domains
        self._last_upload_domains = domains
        return counts

    def _content_blocks(self, data: bytes) -> list[bytes]:
        """Split an image into content-addressed block ids WITHOUT random
        suffixes: blockid == md5(content). Used to detect unchanged blocks
        when computing delta overrides (random suffixes would hide identity)."""
        import hashlib as _hl
        manifest = self.manifest()
        bs = manifest.blocksize
        return [_hl.md5(data[off: off + bs]).digest()
                for off in range(0, len(data), bs)]

    def _content_prefix(self, blockid: bytes) -> bytes:
        return blockid[:16]

    def _read_block(self, blockid: bytes, domain: str = DEFAULT_DOMAIN) -> bytes:
        store = self.store_for(domain)
        if self.cache is not None:
            def fetch(bid: bytes) -> bytes:
                data, _etag = store.get(blockid_to_hex(bid))
                return data
            return self.cache.get_or_fetch(blockid, fetch)
        data, _etag = store.get(blockid_to_hex(blockid))
        return data

    def _read_blocks(self, blockids: list[bytes],
                     domains: list[str] | None = None) -> bytes:
        if domains is None:
            domains = [DEFAULT_DOMAIN] * len(blockids)
        return b"".join(self._read_block(b, d)
                        for b, d in zip(blockids, domains))

    def read_database_bytes(self, db_name: str,
                            at_manifest_version: str | None = None,
                            at_db_version: int | None = None) -> bytes:
        """Read a logical database's image.

        at_manifest_version: read the container as of that manifest version
            (a container timepoint on a multiversion store).
        at_db_version: read the database as of that chain version
            (a database timepoint; the base/delta chain is resolved at that
            version, so history survives compaction).
        """
        manifest = (self.poll_at(at_manifest_version)
                    if at_manifest_version else self.manifest())
        if at_db_version is not None:
            entries = [db for db in manifest.entries(db_name)
                       if db.version <= at_db_version]
            if not entries:
                raise ManifestError(
                    f"no version of {db_name!r} at or before version {at_db_version}")
            db = entries[-1]
        else:
            db = manifest.tip(db_name)
            if db is None:
                raise ManifestError(f"no such database: {db_name}")
        blockids = resolve_blocks(manifest, db)
        if len(self.stores) == 1:
            return self._read_blocks(blockids)
        # multi-domain: route each block by the block map of the image at
        # this version. The map is derived from the image itself (dbstat),
        # so historical images route by the placement they were written with.
        image_hint = None
        # First pass: we need the image to build the map; read default-domain
        # blocks, then map, then re-read everything routed. To avoid a double
        # read of default blocks, build the map from a routed partial read is
        # not possible (map needs full image) - so: read all blocks with a
        # per-domain miss fallback.
        domains = self._domains_for_image(manifest, db_name, db)
        return self._read_blocks(blockids, domains)

    def read_database_bytes_with_wal(self, db_name: str) -> bytes:
        """Read a logical database's EFFECTIVE image: the committed tip plus
        the pending WAL tail folded on in memory (same merge the reader and
        the applier use). Used by WAL-mode write sessions to start their
        working copy from the newest state - including writes other writers
        have appended but the applier has not folded in yet."""
        from .wal import wal_entry_blocks, wal_entry_overrides
        manifest = self._fetch_manifest()
        db = manifest.tip(db_name)
        pending = self.wal_pending(db_name)
        if not pending:
            if db is None:
                raise ManifestError(f"no such database: {db_name}")
            return self.read_database_bytes(db_name)
        if db is None:
            blockids: list[bytes] = []
            domains: list[str] = []
        else:
            blockids = resolve_blocks(manifest, db)
            domains = db.domains or None
            if domains is None and len(self.stores) > 1:
                domains = self._domains_for_image(manifest, db_name, db)
            if domains is None:
                domains = [DEFAULT_DOMAIN] * len(blockids)
            domains = list(domains)
        for w in pending:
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
        # route reads by the merged domains, falling back to a full scan on
        # a stale recorded domain (same semantics as the reader)
        out = bytearray()
        for bid, domain in zip(blockids, domains):
            if not bid:
                raise ManifestError(
                    f"WAL tail for {db_name!r} leaves block gaps "
                    f"(entry seq {w['seq']})")
            try:
                out += self._read_block(bid, domain)
            except NotFound:
                out += self._read_blocks_routed_fallback([bid])
        return bytes(out)

    def _domains_for_image(self, manifest: Manifest, db_name: str,
                           db: ManifestDb) -> list[str]:
        """Per-block domains for a database entry, from the routing pinned
        by the manifest (timepoint-correct).

        Uses dbstat on the resolved image to learn which blocks belong to
        which tablespace; the manifest's routing table maps tablespace ->
        account. Blocks of the default tablespace (schema, freelist,
        unassigned tables) and any block whose tablespace is unassigned map
        to the default domain.
        """
        blockids = resolve_blocks(manifest, db)
        if len(self.stores) == 1:
            return [DEFAULT_DOMAIN] * len(blockids)
        routing = self.read_routing(manifest)
        tablespaces = [Tablespace(name=t["name"], tables=list(t["tables"]),
                                  account=t["account"])
                       for t in routing.get("tablespaces", [])]
        if not tablespaces:
            return [DEFAULT_DOMAIN] * len(blockids)
        # build the map from the image: read blocks with a fallback (try the
        # default domain first, then every other domain) - the map only needs
        # page ownership, which requires the full image
        image = self._read_blocks_routed_fallback(blockids)
        import sqlite3
        import tempfile
        fd, path = tempfile.mkstemp(prefix="blobsql-map-", suffix=".db")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(image)
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            try:
                block_map = build_block_map(conn, tablespaces,
                                            manifest.blocksize)
            finally:
                conn.close()
        finally:
            try:
                os.unlink(path)
            except OSError:
                pass
        ts_to_account = {ts.name: ts.account for ts in tablespaces}
        return [ts_to_account.get(d, DEFAULT_DOMAIN)
                for d in block_map.domain_of_block]

    def _read_blocks_routed_fallback(self, blockids: list[bytes]) -> bytes:
        """Read blocks trying the default domain first, then each other
        domain (used when the routing map itself is being derived)."""
        out = bytearray()
        for bid in blockids:
            data = None
            for domain in [DEFAULT_DOMAIN] + [d for d in self.domain_names()
                                               if d != DEFAULT_DOMAIN]:
                try:
                    data = self._read_block(bid, domain)
                    break
                except NotFound:
                    continue
            if data is None:
                raise NotFound(blockid_to_hex(bid))
            out += data
        return bytes(out)

    # -- delta chains ------------------------------------------------------------

    def history(self, db_name: str) -> list[dict]:
        """Chain history: one entry per live version, oldest first."""
        manifest = self.manifest()
        out = []
        for db in manifest.entries(db_name):
            out.append({
                "version": db.version,
                "dbid": db.dbid,
                "parentid": db.parentid,
                "nblocks": len(db.blocks),
                "nchanged": len(db.overrides) if db.parentid else len(db.blocks),
            })
        return out

    def compact_database(self, db_name: str, at_version: int | None = None,
                         min_age_seconds: float = 0.0,
                         lease_ttl: float = DEFAULT_LEASE_TTL) -> dict:
        """Serverless compaction of a delta chain.

        Runs as an ephemeral, lease-holding job (safe to invoke from a
        function/batch worker). It resolves the database image at the
        requested chain timepoint (`at_version`; default: the current tip),
        writes a NEW full base entry for that exact image, re-parents all
        newer delta layers onto the new base (their sparse overrides stay
        valid because the image at their parent version is unchanged),
        retires the superseded entries (those at/below the compaction
        point) into the delete-list, and commits once, atomically, via
        manifest CAS. Timepoints at or above the compaction version keep
        resolving; older history is reclaimed by cleanup.

        Because blocks are content-addressed, the new base references
        already-stored blocks: compaction moves no block data.

        Returns a summary dict.
        """
        with self._lock:
            lease = self.acquire_lease(db_name, owner=f"compact:{os.getpid()}",
                                       ttl=lease_ttl,
                                       domains=list(self.stores))
            try:
                manifest = self._fetch_manifest()
                attempts = 0
                while True:
                    attempts += 1
                    entries = manifest.entries(db_name)
                    if not entries:
                        raise ManifestError(f"no such database: {db_name}")
                    target = entries[-1] if at_version is None else next(
                        (e for e in entries if e.version == at_version), None)
                    if target is None:
                        raise ManifestError(
                            f"no version {at_version} of {db_name!r} "
                            f"(have versions {[e.version for e in entries]})")
                    if len(entries) == 1 and target.parentid == 0:
                        return {"compacted": False, "reason": "already a single base",
                                "version": target.version}
                    image_blocks = resolve_blocks(manifest, target)
                    # Per-block domains: prefer the domains already pinned on
                    # the target entry (they record where each block id
                    # actually lives); only derive from the image when the
                    # target carries none (legacy entries).
                    domains = target.domains
                    if not domains and len(self.stores) > 1:
                        domains = self._domains_for_image(
                            manifest, db_name, target)
                    if not domains:
                        domains = [DEFAULT_DOMAIN] * len(image_blocks)
                    image = self._read_blocks(image_blocks, domains)
                    new_base = ManifestDb(dbid=manifest.next_dbid(), name=db_name,
                                          version=target.version,
                                          blocks=list(image_blocks))
                    new_base.domains = list(domains)
                    manifest.databases.append(new_base)
                    manifest.databases.sort(key=lambda d: d.dbid)
                    # Re-parent layers after the target onto the new base.
                    # Each layer's sparse overrides must be recomputed against
                    # the new base, chained through the layers in between:
                    # an override is only needed where the layer's resolved
                    # image differs from the NEW base's image.
                    reparented = 0
                    base_img = list(image_blocks)
                    for e in entries:
                        if e.version <= target.version:
                            continue
                        resolved = resolve_blocks(manifest, e)
                        e.parentid = new_base.dbid
                        e.blocks = list(resolved)  # materialize against new base
                        e.overrides = {
                            i: b for i, b in enumerate(resolved)
                            if i >= len(base_img) or base_img[i][:16] != b[:16]
                        }
                        # placement: recompute per-block domains for the
                        # re-parented layer from the NEW base image (the
                        # layer's blocks are a subset of it, so the domains
                        # map is the same per offset)
                        if len(self.stores) > 1:
                            e.domains = [
                                domains[i] if i < len(domains)
                                else DEFAULT_DOMAIN
                                for i in range(len(resolved))]
                        reparented += 1
                    # Retire only the entries at/below the compaction point.
                    # The new base carries the target's exact image under the
                    # target's version number, and newer layers were already
                    # re-parented onto it, so timepoints at or above the
                    # compaction version survive; older history is reclaimed.
                    retired = 0
                    before = manifest.all_blockids()
                    for e in entries:
                        if e.version > target.version:
                            continue  # re-parented layer, stays live
                        e.deleted = True
                        e.blocks = []
                        e.overrides = {}
                        e.domains = []
                        retired += 1
                    after = manifest.all_blockids()
                    unreferenced = before - after
                    for b in unreferenced:
                        manifest.add_to_delete_list([b], int(_now()))
                    try:
                        self._commit_manifest(manifest)
                        break
                    except PreconditionFailed:
                        if attempts > 50:
                            raise WriteConflict(
                                f"could not compact {db_name!r} after {attempts} attempts")
                        manifest = self._fetch_manifest()
                return {
                    "compacted": True,
                    "version": target.version,
                    "new_base_dbid": new_base.dbid,
                    "reparented_layers": reparented,
                    "retired_entries": retired,
                    "unreferenced_blocks": len(unreferenced),
                }
            finally:
                try:
                    self.release_lease(db_name, lease)
                except Exception:
                    pass

    def _compaction_domains(self, manifest: Manifest, db_name: str,
                            target: ManifestDb) -> list[str]:
        return self._domains_for_image(manifest, db_name, target)

    # -- cleanup ---------------------------------------------------------------

    def find_orphans(self) -> list[tuple[str, bytes]]:
        """Blocks present in storage but referenced by no live manifest entry.

        Scans every domain. Only .bcv objects are considered. Blocks on the
        delete-list are referenced (pending deletion) and are not orphans.
        Returns (domain, blockid) pairs.
        """
        manifest = self.manifest()
        namesize = manifest.namesize
        referenced = manifest.referenced_with_delete_list()
        orphans: list[tuple[str, bytes]] = []
        for domain in self.domain_names():
            for info in self.store_for(domain).list(prefix=""):
                bid = hex_to_blockid(info.key, namesize)
                if bid is None or bid in referenced:
                    continue
                orphans.append((domain, bid))
        return orphans

    def cleanup(self, min_age_seconds: float = 3600.0) -> int:
        """Delete delete-list entries older than min_age, and orphan blocks.

        Deletes are version-scoped where the store supports it; blocks are
        immutable and content-addressed, so a permanent versioned delete is
        safe: no live manifest can reference them (they are unreferenced by
        definition of delete-list/orphan).

        Returns the number of objects deleted.
        """
        deleted = 0
        with self._lock:
            manifest = self._fetch_manifest()
            while True:
                cutoff = _now() - min_age_seconds
                stale = [e for e in manifest.delete_list if e.timestamp <= cutoff]
                remaining = [e for e in manifest.delete_list if e.timestamp > cutoff]
                if len(remaining) != len(manifest.delete_list):
                    manifest.delete_list = remaining
                try:
                    self._commit_manifest(manifest)
                except PreconditionFailed:
                    manifest = self._fetch_manifest()
                    continue
                for e in stale:
                    for domain in self.domain_names():
                        try:
                            self.store_for(domain).delete(
                                blockid_to_hex(e.blockid))
                            deleted += 1
                        except NotFound:
                            deleted += 1
                break
        for domain, bid in self.find_orphans():
            try:
                self.store_for(domain).delete(blockid_to_hex(bid))
                deleted += 1
            except NotFound:
                pass
        # GC applied WAL entries: entries with seq <= manifest.wal_seq that
        # are older than min_age (the applier GCs eagerly after each commit,
        # but a crashed applier leaves them; cleanup reclaims them). Only
        # entries in the applied ring or below wal_seq are eligible, so a
        # pending (unapplied) entry is never deleted.
        manifest = self.manifest()
        wal_cutoff = manifest.wal_seq
        applied = manifest.wal_applied_set()
        if wal_cutoff or applied:
            wal_cutoff_time = _now() - min_age_seconds
            for info in self.store.list(prefix="_wal/"):
                parsed = parse_wal_key(info.key)
                if parsed is None:
                    continue
                seq, _key_writer = parsed
                # Check if this entry is applied: read the entry JSON to get
                # the writer id (it is inside the JSON, not in the key)
                try:
                    raw, _etag = self.store.get(info.key)
                    entry = json.loads(raw)
                except NotFound:
                    continue  # already deleted
                writer = entry.get("writer", "")
                if seq > wal_cutoff and (seq, writer) not in applied:
                    continue  # pending: not ours to delete
                if entry.get("timestamp", 0) <= wal_cutoff_time:
                    try:
                        self.store.delete(info.key)
                        deleted += 1
                    except NotFound:
                        pass
        return deleted

    # -- leases ------------------------------------------------------------------

    def _lease_key(self, db_name: str, domain: str = DEFAULT_DOMAIN) -> str:
        if domain == DEFAULT_DOMAIN:
            return f"{LEASE_PREFIX}{db_name}.json"
        return f"{LEASE_PREFIX}{domain}/{db_name}.json"

    def acquire_lease(self, db_name: str, owner: str | None = None,
                      ttl: float = DEFAULT_LEASE_TTL,
                      domains: list[str] | None = None) -> dict:
        """Take the write lease for a database (create-if-absent + CAS renew).

        With multiple domains, a lease is taken on EVERY domain (each domain
        holds a copy of the lease object). The returned lease dict carries
        the per-domain tokens under "domains". This serializes writers
        globally (any table) when called with all domains, and per-tablespace
        when called with the domains a write session will touch: two writers
        touching disjoint tablespaces hold disjoint lease sets and may commit
        concurrently.
        """
        owner = owner or f"{os.getpid()}:{secrets.token_hex(4)}"
        token = secrets.token_hex(16)
        now = _now()
        targets = domains if domains is not None else list(self.stores)
        lease: dict = {"owner": owner, "token": token,
                       "expires": now + ttl, "domains": {}}
        try:
            for domain in targets:
                self._acquire_lease_on(db_name, domain, lease)
            return lease
        except Exception:
            # roll back any leases already taken
            self._rollback_lease(db_name, lease)
            raise

    def _acquire_lease_on(self, db_name: str, domain: str, lease: dict) -> None:
        owner, token = lease["owner"], lease["token"]
        now = _now()
        key = self._lease_key(db_name, domain)
        store = self.store_for(domain)
        try:
            raw, etag = store.get(key)
            current = json.loads(raw)
            if current.get("expires", 0) > now:
                raise LeaseError(
                    f"database {db_name!r} on domain {domain!r} is leased by "
                    f"{current.get('owner')} until "
                    f"{int(current['expires'] - now)}s from now")
            current = {"owner": owner, "token": token,
                       "expires": lease["expires"]}
            store.put(key, json.dumps(current).encode(), if_match=etag)
            lease["domains"][domain] = {"token": token, "key": key}
        except NotFound:
            current = {"owner": owner, "token": token,
                       "expires": lease["expires"]}
            try:
                store.put(key, json.dumps(current).encode(),
                          if_none_match=True)
            except PreconditionFailed:
                raise LeaseError(
                    f"database {db_name!r} lease on domain {domain!r} "
                    f"was taken concurrently")
            lease["domains"][domain] = {"token": token, "key": key}

    def _rollback_lease(self, db_name: str, lease: dict) -> None:
        for domain, info in lease.get("domains", {}).items():
            try:
                store = self.store_for(domain)
                key = info["key"]
                raw, etag = store.get(key)
                current = json.loads(raw)
                if current.get("token") == info["token"]:
                    store.delete(key, if_match=etag)
            except Exception:
                pass

    def renew_lease(self, db_name: str, lease: dict,
                    ttl: float = DEFAULT_LEASE_TTL) -> dict:
        if lease.get("expires", 0) <= _now():
            raise LeaseError(f"lease on {db_name!r} has expired")
        for domain in list(lease.get("domains", {})):
            key = self._lease_key(db_name, domain)
            store = self.store_for(domain)
            raw, etag = store.get(key)
            current = json.loads(raw)
            if current.get("token") != lease["domains"][domain]["token"]:
                raise LeaseError(f"lease on {db_name!r} ({domain}) was taken over")
            current = dict(current, expires=_now() + ttl)
            store.put(key, json.dumps(current).encode(), if_match=etag)
        lease = dict(lease, expires=_now() + ttl)
        return lease

    def release_lease(self, db_name: str, lease: dict) -> None:
        for domain, info in lease.get("domains", {}).items():
            try:
                store = self.store_for(domain)
                key = info["key"]
                raw, etag = store.get(key)
                current = json.loads(raw)
                if current.get("token") == info["token"]:
                    store.delete(key, if_match=etag)
            except NotFound:
                pass

    def held_domains(self, lease: dict) -> list[str]:
        return sorted(lease.get("domains", {}))


def open_container(store: BlobStore, cache_dir: str | None = None,
                   name: str = "container") -> Container:
    cache = BlockCache(cache_dir) if cache_dir else None
    return Container(store, cache=cache, name=name)
