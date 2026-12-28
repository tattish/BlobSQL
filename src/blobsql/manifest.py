"""Cloud Backed SQLite manifest, binary format version 4.

Faithful port of the manifest serialization in bcvutil.c (bcvManifestCompose /
bcvManifestParse). All integers are big-endian.

Layout:
    Header (24 bytes):
        u32 version (=4), u32 blocksize, u32 nDb, u32 nDelete,
        u32 namesize (12..32), u32 maxDbId
    Per-database header (152 bytes each):
        u32 dbid, u32 parentid, u32 version, u32 blocklist_offset,
        u32 nBlocks (| 0x80000000 if db is deleted), u32 nEntries,
        128 bytes zero-padded utf-8 name
    Delete list: nDelete entries of (namesize bytes blockid, u64 timestamp)
    Block lists, at the offsets named in the db headers:
        parentid == 0: packed blockids, namesize bytes each
        parentid != 0: sparse entries of (u32 block_offset, namesize-byte id),
                       written only for blocks that differ from the parent
"""

from __future__ import annotations

import json
import struct
from dataclasses import dataclass, field

MANIFEST_VERSION = 4
MANIFEST_FILE = "manifest.bcv"
KV_FILE = "bcv_kv.bcv"

# trailing extension markers (appended after the CBS block lists; upstream
# CBS tooling stops at the block lists and never reads them)
_ROUTING_MARKER = b"\x00SQCR"  # routing sidecar pin (tablespace assignments)
_DOMAINS_MARKER = b"\x00SQCD"  # per-block storage domains (multi-account)
_WAL_SEQ_MARKER = b"\x00SQCW"  # WAL: last applied seq + applied/skipped rings

DBNAME_SIZE = 128
MIN_NAMEBYTES = 12
MAX_NAMEBYTES = 32
MIN_MD5_NAMEBYTES = 24
DEFAULT_NAMEBYTES = 16
DEFAULT_BLOCKSIZE = 4 * 1024 * 1024

_DELETED_FLAG = 0x80000000


class ManifestError(Exception):
    pass


@dataclass
class ManifestDb:
    dbid: int
    name: str
    version: int = 1
    parentid: int = 0
    blocks: list[bytes] = field(default_factory=list)
    deleted: bool = False
    # sparse overrides when parentid != 0: block_offset -> blockid
    overrides: dict[int, bytes] = field(default_factory=dict)
    # per-block storage domains (multi-account containers); empty for
    # single-domain containers (everything is on "default")
    domains: list[str] = field(default_factory=list)
    # WAL fold provenance (Phase 2 hardening): the (seq, writer) pair this
    # chain entry was folded from, if it was a WAL fold. Positive evidence
    # for the applier's consistency guard: a base pair is verifiably folded
    # iff some live chain entry carries its (wal_seq, wal_writer) - this
    # survives the bounded applied ring aging out. Serialized in the WAL
    # extension section ("sources"); None for Phase-1 commits and pre-field
    # manifests.
    wal_seq: int | None = None
    wal_writer: str | None = None


@dataclass
class DeleteEntry:
    blockid: bytes
    timestamp: int


@dataclass
class Manifest:
    blocksize: int = DEFAULT_BLOCKSIZE
    namesize: int = DEFAULT_NAMEBYTES
    max_dbid: int = 0
    databases: list[ManifestDb] = field(default_factory=list)
    delete_list: list[DeleteEntry] = field(default_factory=list)
    etag: str | None = None
    version_id: str | None = None  # blob-store version id of this manifest object
    routing_version_id: str | None = None  # version id of the routing sidecar
    # Phase 2 (WAL batching): last WAL sequence number folded into this
    # manifest (0 = none yet), plus a bounded ring of recently applied
    # (seq, writer) pairs. The ring lets a racing appender tell "my entry
    # was applied" apart from "my entry was stranded below wal_seq" after
    # its PUT (see Container.wal_append / apply_wal). wal_skipped is the
    # bounded ring of (seq, writer) pairs the applier's consistency guard
    # refused to fold (stale base) - tombstoned entries are never folded
    # and are filtered out of wal_pending, so readers and writers never
    # see them. Serialized in the trailing extension section; omitted when
    # wal_seq is 0 (Phase 1 manifests stay byte-identical).
    wal_seq: int = 0
    wal_applied: list = field(default_factory=list)
    wal_skipped: list = field(default_factory=list)
    # Cumulative tombstone counter (monotonic; the wal_skipped ring above is
    # bounded, so this is the true total for monitoring tombstone rate).
    wal_skipped_total: int = 0

    def wal_applied_set(self) -> set:
        return set((s, w) for s, w in self.wal_applied)

    def wal_skipped_set(self) -> set:
        return set((s, w) for s, w in self.wal_skipped)

    # -- lookups -----------------------------------------------------------

    def entries(self, name: str) -> list[ManifestDb]:
        """All live entries with this name, in chain order (base first).

        A logical database may have several same-named entries forming a
        delta chain: the base (parentid == 0, full block list) followed by
        delta layers (sparse overrides relative to their parent). Chain
        order is version order; versions are monotonic per logical database
        and survive compaction, so a version number is a stable timepoint.
        """
        live = [db for db in self.databases if not db.deleted and db.name == name]
        return sorted(live, key=lambda d: d.version)

    def tip(self, name: str) -> ManifestDb | None:
        """The newest live entry for a logical database name."""
        e = self.entries(name)
        return e[-1] if e else None

    def find(self, name: str) -> ManifestDb | None:
        return self.tip(name)

    def find_by_id(self, dbid: int) -> ManifestDb | None:
        for db in self.databases:
            if db.dbid == dbid:
                return db
        return None

    def live_databases(self) -> list[ManifestDb]:
        return [db for db in self.databases if not db.deleted]

    def next_dbid(self) -> int:
        self.max_dbid += 1
        return self.max_dbid

    # -- mutation helpers --------------------------------------------------

    def add_database(self, name: str, blocks: list[bytes], dbid: int | None = None) -> ManifestDb:
        if self.entries(name):
            raise ManifestError(f"database already exists: {name}")
        if dbid is None:
            dbid = self.next_dbid()
        db = ManifestDb(dbid=dbid, name=name, blocks=list(blocks))
        self.databases.append(db)
        self.databases.sort(key=lambda d: d.dbid)
        return db

    def add_delta(self, name: str, parentid: int, nblocks: int,
                  overrides: dict[int, bytes], version: int) -> ManifestDb:
        """Append a delta layer for a logical database.

        Creates a new same-named entry whose block list is sparse overrides
        relative to the entry with id `parentid` (CBS parent-delta format).
        """
        db = ManifestDb(dbid=self.next_dbid(), name=name, version=version,
                        parentid=parentid, blocks=[b""] * nblocks,
                        overrides=dict(overrides))
        self.databases.append(db)
        self.databases.sort(key=lambda d: d.dbid)
        return db

    def remove_database(self, name: str) -> ManifestDb:
        db = self.find(name)
        if db is None:
            raise ManifestError(f"no such database: {name}")
        db.deleted = True
        db.blocks = []
        db.overrides = {}
        db.version += 1
        return db

    def copy_database(self, src_name: str, dst_name: str) -> ManifestDb:
        """Copy a database sharing all blocks with the original (block sharing)."""
        src = self.find(src_name)
        if src is None:
            raise ManifestError(f"no such database: {src_name}")
        if self.entries(dst_name):
            raise ManifestError(f"database already exists: {dst_name}")
        dbid = self.next_dbid()
        db = ManifestDb(dbid=dbid, name=dst_name, parentid=src.dbid,
                        blocks=resolve_blocks(self, src))
        self.databases.append(db)
        self.databases.sort(key=lambda d: d.dbid)
        return db

    def replace_blocks(self, db: ManifestDb, blocks: list[bytes]) -> None:
        """Replace a database's block list (used after a write session)."""
        if db.parentid != 0:
            parent = self.find_by_id(db.parentid)
            base = resolve_blocks(self, parent) if parent else []
            db.overrides = {
                i: b for i, b in enumerate(blocks)
                if i >= len(base) or base[i] != b
            }
            db.blocks = list(blocks)
        else:
            db.blocks = list(blocks)
        db.version += 1

    def add_to_delete_list(self, blockids: list[bytes], timestamp: int) -> None:
        self.delete_list.extend(DeleteEntry(b, timestamp) for b in blockids)

    def all_blockids(self) -> set[bytes]:
        ids: set[bytes] = set()
        for db in self.live_databases():
            for bid in resolve_blocks(self, db):
                if bid:
                    ids.add(bid)
        return ids

    def referenced_with_delete_list(self) -> set[bytes]:
        ids = self.all_blockids()
        ids.update(e.blockid for e in self.delete_list)
        return ids

    # -- serialization -----------------------------------------------------

    def compose(self) -> bytes:
        out = bytearray()
        out += struct.pack(">6I", MANIFEST_VERSION, self.blocksize,
                           len(self.databases), len(self.delete_list),
                           self.namesize, self.max_dbid)
        dbhdrs = bytearray()
        blocklists = bytearray()
        offset = 24 + 152 * len(self.databases) + (self.namesize + 8) * len(self.delete_list)
        for db in self.databases:
            nblocks = len(db.blocks)
            stored = nblocks | (_DELETED_FLAG if db.deleted else 0)
            if db.parentid != 0:
                parent = self.find_by_id(db.parentid)
                base = resolve_blocks(self, parent) if parent else []
                resolved = resolve_blocks(self, db)
                # compare content hashes (md5 prefixes): unchanged blocks are
                # content-identical even when stored under different ids
                diffs = {
                    i: b for i, b in enumerate(resolved)
                    if i >= len(base) or base[i][:16] != b[:16]
                }
                entries = bytearray()
                for i in sorted(diffs):
                    entries += struct.pack(">I", i) + diffs[i]
                nentries = len(diffs)
            else:
                entries = b"".join(db.blocks)
                nentries = nblocks
            dbhdrs += struct.pack(">6I", db.dbid, db.parentid, db.version,
                                  offset + len(blocklists), stored, nentries)
            name = db.name.encode("utf-8")[: DBNAME_SIZE - 1]
            dbhdrs += name + b"\x00" * (DBNAME_SIZE - len(name))
            blocklists += entries
        out += dbhdrs
        for e in self.delete_list:
            out += e.blockid + struct.pack(">Q", e.timestamp)
        out += blocklists
        if self.routing_version_id:
            # trailing marker: the manifest is not CBS-pure when it carries a
            # routing pin; upstream tooling stops at the block lists, so this
            # is appended after them (see parse)
            rid = self.routing_version_id.encode("utf-8")
            out += _ROUTING_MARKER + struct.pack(">I", len(rid)) + rid
        # per-block storage domains, keyed by dbid (names repeat across a
        # delta chain); omitted entirely for single-domain containers
        domains = {db.dbid: list(db.domains) for db in self.databases
                   if db.domains}
        if domains:
            blob = json.dumps(domains, separators=(",", ":")).encode("utf-8")
            out += _DOMAINS_MARKER + struct.pack(">I", len(blob)) + blob
        # WAL state (Phase 2): last applied seq + the applied/skipped rings;
        # omitted when wal_seq is 0 (Phase 1 manifests stay byte-identical).
        # "sources" records the WAL fold provenance of chain entries (guard
        # evidence); "skipped_total" is the cumulative tombstone counter.
        if self.wal_seq:
            blob = json.dumps(
                {"seq": self.wal_seq,
                 "applied": [[s, w] for s, w in self.wal_applied[-1024:]],
                 "skipped": [[s, w] for s, w in self.wal_skipped[-1024:]],
                 "skipped_total": self.wal_skipped_total,
                 "sources": [[db.dbid, db.wal_seq, db.wal_writer]
                             for db in self.databases
                             if db.wal_seq is not None]},
                separators=(",", ":")).encode("utf-8")
            out += _WAL_SEQ_MARKER + struct.pack(">I", len(blob)) + blob
        return bytes(out)

    @classmethod
    def parse(cls, data: bytes, etag: str | None = None,
              version_id: str | None = None) -> "Manifest":
        if len(data) < 24:
            raise ManifestError("manifest too small")
        version, blocksize, ndb, ndelete, namesize, max_dbid = struct.unpack(">6I", data[:24])
        if version != MANIFEST_VERSION:
            raise ManifestError(f"bad manifest version - expected {MANIFEST_VERSION}, found {version}")
        if not (MIN_NAMEBYTES <= namesize <= MAX_NAMEBYTES):
            raise ManifestError(f"bad namesize: {namesize}")
        dbs: list[ManifestDb] = []
        delbase = 24 + 152 * ndb
        blocklists_end = delbase  # block lists start after deletes; track max end
        for i in range(ndb):
            off = 24 + 152 * i
            dbid, parentid, ver, bloff, nblocks, nentries = struct.unpack(">6I", data[off:off + 24])
            deleted = bool(nblocks & _DELETED_FLAG)
            nblocks &= 0x7FFFFFFF
            if not deleted and nblocks:
                blocklists_end = max(
                    blocklists_end,
                    bloff + (nentries * (4 + namesize) if parentid
                             else nblocks * namesize))
            name = data[off + 24: off + 24 + DBNAME_SIZE].split(b"\x00", 1)[0].decode("utf-8")
            blocks: list[bytes] = []
            overrides: dict[int, bytes] = {}
            if nblocks and not deleted:
                if parentid:
                    overrides = {}
                    p = bloff
                    for _ in range(nentries):
                        boff = struct.unpack(">I", data[p:p + 4])[0]
                        overrides[boff] = data[p + 4: p + 4 + namesize]
                        p += 4 + namesize
                    blocks = [b""] * nblocks
                else:
                    blocks = [data[bloff + j * namesize: bloff + (j + 1) * namesize]
                              for j in range(nblocks)]
            dbs.append(ManifestDb(dbid=dbid, name=name, version=ver,
                                  parentid=parentid, blocks=blocks,
                                  overrides=overrides, deleted=deleted))
        deletes = []
        p = delbase
        for _ in range(ndelete):
            deletes.append(DeleteEntry(data[p: p + namesize],
                                       struct.unpack(">Q", data[p + namesize: p + namesize + 8])[0]))
            p += namesize + 8
        # the routing marker follows the block lists (which start after the
        # delete list); find the end of the block lists from the db headers
        routing_version_id = None
        p = blocklists_end
        if data[p:p + 5] == _ROUTING_MARKER:
            rlen = struct.unpack(">I", data[p + 5: p + 9])[0]
            routing_version_id = data[p + 9: p + 9 + rlen].decode("utf-8")
            p += 9 + rlen
        # optional domains section after the routing marker
        domains_by_dbid: dict[int, list[str]] = {}
        if data[p:p + 5] == _DOMAINS_MARKER:
            dlen = struct.unpack(">I", data[p + 5: p + 9])[0]
            blob = data[p + 9: p + 9 + dlen]
            domains_by_dbid = {int(k): list(v)
                               for k, v in json.loads(blob).items()}
            p += 9 + dlen
        for db in dbs:
            db.domains = domains_by_dbid.get(db.dbid, [])
        # optional WAL state section after the domains marker
        wal_seq = 0
        wal_applied: list = []
        wal_skipped: list = []
        wal_skipped_total = 0
        wal_sources: dict[int, tuple[int, str]] = {}
        if data[p:p + 5] == _WAL_SEQ_MARKER:
            wlen = struct.unpack(">I", data[p + 5: p + 9])[0]
            blob = data[p + 9: p + 9 + wlen]
            wobj = json.loads(blob)
            wal_seq = int(wobj["seq"])
            wal_applied = [(int(s), str(w))
                           for s, w in wobj.get("applied", [])]
            wal_skipped = [(int(s), str(w))
                           for s, w in wobj.get("skipped", [])]
            wal_skipped_total = int(wobj.get("skipped_total", 0))
            for dbid, s, w in wobj.get("sources", []):
                wal_sources[int(dbid)] = (int(s), str(w))
        for db in dbs:
            src = wal_sources.get(db.dbid)
            if src is not None:
                db.wal_seq, db.wal_writer = src
        return cls(blocksize=blocksize, namesize=namesize, max_dbid=max_dbid,
                   databases=dbs, delete_list=deletes, etag=etag,
                   version_id=version_id,
                   routing_version_id=routing_version_id,
                   wal_seq=wal_seq, wal_applied=wal_applied,
                   wal_skipped=wal_skipped,
                   wal_skipped_total=wal_skipped_total)


def resolve_blocks(manifest: Manifest, db: ManifestDb) -> list[bytes]:
    """Return the full block list for db, applying the whole parent-delta chain.

    A delta layer records sparse overrides against its parent's image. The
    layer's own image is (a) its materialized `blocks` list when present
    (in-memory layers created by delta writes), or (b) the parent image with
    the sparse overrides applied (layers parsed from a serialized manifest,
    where `blocks` holds empty placeholders).

    Iterative over the parent chain: chain depth is not bounded by Python's
    recursion limit (the recursive version raised RecursionError on chains
    deeper than ~1000 during compose, which masked the ring-aging guard
    scenario at exactly those depths).
    """
    # collect the chain from db up to the root (or a missing parent)
    chain = []
    cur: ManifestDb | None = db
    while cur is not None and cur.parentid != 0:
        chain.append(cur)
        cur = manifest.find_by_id(cur.parentid)
    if cur is not None:
        chain.append(cur)  # the root (parentid == 0)
    # resolve from the root down; a missing parent resolves to []
    base: list[bytes] = []
    for layer in reversed(chain):
        if layer.parentid == 0:
            base = list(layer.blocks)
            continue
        while len(base) < len(layer.blocks):
            base.append(b"")
        base = base[: len(layer.blocks)]
        # materialized image: overrides that match the materialized blocks
        # are redundant; only apply sparse overrides onto placeholder slots
        materialized = (bool(layer.blocks)
                        and not any(not b for b in layer.blocks))
        if materialized:
            base = list(layer.blocks)
            continue
        for off, blkid in layer.overrides.items():
            if 0 <= off < len(base):
                base[off] = blkid
    return base


def blockid_to_hex(blockid: bytes) -> str:
    return blockid.hex().upper() + ".bcv"


def hex_to_blockid(name: str, namesize: int) -> bytes | None:
    if not name.endswith(".bcv"):
        return None
    try:
        raw = bytes.fromhex(name[:-4])
    except ValueError:
        return None
    return raw if len(raw) == namesize else None
