"""Write-ahead log (WAL) for serverless batched commits.

Phase 2 concurrency: instead of every writer racing on the manifest CAS,
writers append a small WAL entry to the blob store (create-if-absent PUT on
a unique key - no CAS, no conflict). A serverless applier (an ephemeral,
lease-holding job, exactly like compaction) folds pending WAL entries into
the manifest with one CAS commit, batching N writes into one commit.

Storage layout (all in the default domain):

    _wal/<db>/<seq:020d>-<writer>.json   WAL entries (append-only, immutable)
    manifest.bcv                          tracks wal_seq + applied ring

WAL entry format (JSON):

    {
      "seq": 42,                          monotonic sequence number
      "writer": "abc123",                 writer id
      "base_version": 3,                  chain version the writer started from
      "base_cutoff": 3,                   manifest wal_seq at snapshot time
      "base_pending": [[5, "def456"]],     (seq, writer) pairs pending at snapshot
      "nblocks": 11,                      total blocks in the new image
      "full": false,                      true = full block list
      "blocks": null,                     [hex blockid, ...] when full=true
      "overrides": {"5": "HEXID", ...},   sparse overrides when full=false
      "domains": ["default", "cold", ...], per-block storage domains
      "timestamp": 1234567890.123
    }

`full` is true for (a) the database's first write and (b) a non-delta write
onto an existing database (the applier replaces the block list, same as a
Phase 1 full commit); it is false for delta writes onto an existing
database (the applier appends a sparse layer).

`base_cutoff` / `base_pending` let the applier verify, at fold time, that
the state at this entry's seq still equals the writer's base state
(consistency-based folding): the entry folds only when the fold position
equals `base_version`, every `base_pending` pair has been folded, and no
entry below this seq outside the base was folded since `base_cutoff`.
Otherwise the applier tombstones the entry into the manifest's
`wal_skipped` ring instead of folding it.

The applier (Container.apply_wal) is stateless and crash-safe:

1. Take lease on all domains.
2. Fetch a FRESH manifest; read wal_seq (last applied seq) and the applied
   ring (recent (seq, writer) pairs).
3. List _wal/<db>/; collect every entry that is not in the applied ring:
   entries with seq > wal_seq, plus stranded entries (seq <= wal_seq but
   not in the ring - folded in by a racing applier that read a stale
   manifest; the repair pass makes them visible instead of lost).
4. Replay each entry as a manifest entry (add_database or add_delta),
   assigning version = previous_version + 1, and record its (seq, writer)
   in the ring.
5. Set manifest.wal_seq = max applied seq.
6. One manifest CAS commit (atomic: entries + wal_seq + ring land together).
7. Best-effort GC: delete the applied entry objects.
8. Release lease, exit.

If the process crashes at any point, the next invocation re-reads from
storage and resumes: the manifest CAS makes step 6 atomic, and the applied
ring (updated in the same commit) lets a racing appender tell "my entry
was applied" apart from "my entry was stranded" after its PUT.

Readers that need fresh data can read the WAL tail (entries with
seq > manifest.wal_seq, not in the ring) and apply them in-memory before
materializing. This is read-only - no lease, no write.

Writers can opportunistically self-apply after appending (if the WAL tail
is large enough). This makes the system self-tuning: high write rate ->
writers batch more; low write rate -> each write applies immediately
(degenerates to Phase 1 latency).
"""

from __future__ import annotations

import json
import re
import time
import uuid

WAL_PREFIX = "_wal/"
# WAL entry keys are ``_wal/<db>/<seq:020d>.json`` — the seq is the ONLY
# variable part of the key. This makes create-if-absent (If-None-Match: *)
# on the key an atomic seq allocation: only one writer (process or thread)
# can claim a given seq; the loser retries with seq+1. The writer id lives
# INSIDE the entry JSON, not in the key.
WAL_ENTRY_RE = re.compile(r"^(\d{20})\.json$")

# how many (seq, writer) pairs the manifest's applied ring keeps
WAL_APPLIED_RING = 1024


def wal_key(db_name: str, seq: int, writer: str = "") -> str:
    """WAL entry key: ``_wal/<db>/<seq:020d>.json``.

    The writer id is NOT part of the key (it is inside the entry JSON).
    This is what makes create-if-absent a correct seq allocation primitive
    across processes: two concurrent writers racing for the same seq —
    exactly one wins the PUT, the other gets PreconditionFailed and retries
    with seq+1.
    """
    return f"{WAL_PREFIX}{db_name}/{seq:020d}.json"


def parse_wal_key(key: str) -> tuple[int, str] | None:
    """Parse a WAL entry key -> (seq, writer). Returns None if not a WAL entry.

    The key is ``_wal/<db>/<seq:020d>.json``. The database name may itself
    contain ``/`` (nested names), so we split from the right: take the last
    path component as the entry filename. The writer id is NOT in the key
    (it is inside the entry JSON); this function returns an empty string for
    the writer component when parsing a key alone. Callers that need the
    writer id should read the entry JSON.
    """
    if not key.startswith(WAL_PREFIX):
        return None
    rest = key[len(WAL_PREFIX):]          # <db>/<seq>.json
    filename = rest.rsplit("/", 1)[-1]    # <seq>.json
    m = WAL_ENTRY_RE.match(filename)
    if not m:
        return None
    return int(m.group(1)), ""


def make_wal_entry(seq: int, writer: str, base_version: int,
                   nblocks: int, *,
                   full: bool = False,
                   blocks: list[bytes] | None = None,
                   overrides: dict[int, bytes] | None = None,
                   domains: list[str] | None = None,
                   base_cutoff: int | None = None,
                   base_pending: list | None = None) -> dict:
    """Build a WAL entry dict. Block ids are hex-encoded for JSON.

    base_cutoff / base_pending describe the writer's base state for the
    applier's consistency guard (Phase 2 hardening): base_cutoff is the
    manifest wal_seq at snapshot time, base_pending the (seq, writer)
    pairs pending at snapshot time. Entries carrying these fields are
    folded only when the applier's fold position still matches that base;
    legacy entries without them fold unguarded (backward compatibility).
    """
    entry: dict = {
        "seq": seq,
        "writer": writer,
        "base_version": base_version,
        "nblocks": nblocks,
        "full": full,
        "blocks": None,
        "overrides": None,
        "domains": domains or [],
        "timestamp": time.time(),
    }
    if base_cutoff is not None:
        entry["base_cutoff"] = base_cutoff
    if base_pending is not None:
        entry["base_pending"] = [[int(s), str(w)] for s, w in base_pending]
    if full:
        entry["blocks"] = [b.hex().upper() for b in (blocks or [])]
    else:
        entry["overrides"] = {str(k): v.hex().upper()
                              for k, v in (overrides or {}).items()}
    return entry


def serialize_wal_entry(entry: dict) -> bytes:
    return json.dumps(entry, sort_keys=True).encode("utf-8")


def parse_wal_entry(data: bytes) -> dict:
    return json.loads(data)


def wal_entry_overrides(entry: dict, namesize: int) -> dict[int, bytes]:
    """Decode the overrides dict from a WAL entry -> {offset: blockid bytes}."""
    raw = entry.get("overrides") or {}
    return {int(k): bytes.fromhex(v) for k, v in raw.items()}


def wal_entry_blocks(entry: dict, namesize: int) -> list[bytes]:
    """Decode the full block list from a WAL entry -> [blockid bytes, ...]."""
    raw = entry.get("blocks") or []
    return [bytes.fromhex(v) for v in raw]


def new_writer_id() -> str:
    return uuid.uuid4().hex[:12]
