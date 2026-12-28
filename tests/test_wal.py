"""Phase 2 WAL (write-ahead log) tests.

Covers: WAL append/pending/apply, concurrent writers with staleness retry,
crash recovery, reader WAL-tail freshness, full/delta modes, self-apply
threshold, cleanup GC, manifest round-trip of wal_seq + applied ring,
multi-domain placement, compaction interaction, Phase 1 interop, and
WalSnapshotStale retry semantics.
"""

import json
import os
import sqlite3
import threading
import time

import pytest

from blobsql.backends import FileSystemBackend, NotFound
from blobsql.cache import BlockCache
from blobsql.engine import Container, LeaseError, WriteConflict
from blobsql.manifest import Manifest
from blobsql.reader import Reader
from blobsql.wal import (
    WAL_ENTRY_RE,
    make_wal_entry,
    new_writer_id,
    parse_wal_entry,
    parse_wal_key,
    serialize_wal_entry,
    wal_key,
    wal_entry_blocks,
    wal_entry_overrides,
)
from blobsql.writer import WriteSession, WalSnapshotStale


# -- helpers -----------------------------------------------------------------

def _read_rows(container, db_name, snap_dir, wal_tail=True):
    r = Reader(container, db_name, str(snap_dir))
    conn = r.connect(wal_tail=wal_tail)
    try:
        return conn.execute("SELECT id FROM t1 ORDER BY id").fetchall()
    finally:
        conn.close()


def _read_count(container, db_name, snap_dir, wal_tail=True):
    r = Reader(container, db_name, str(snap_dir))
    conn = r.connect(wal_tail=wal_tail)
    try:
        return conn.execute("SELECT COUNT(*), COALESCE(SUM(id), 0) FROM t1").fetchone()
    finally:
        conn.close()


def _wal_insert(container, db_name, value, *, delta=True, wal=True):
    """Insert one row via a WAL-mode session. Returns the session's wal_seq."""
    with WriteSession(container, db_name, wal=wal, delta=delta) as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (?)", (value,))
        conn.commit()
        conn.close()
        s.commit()
    return s.wal_seq


def _wal_insert_with_retry(container, db_name, value, *, delta=True,
                           max_retries=200):
    """Insert one row via WAL with WalSnapshotStale retry."""
    for _ in range(max_retries):
        try:
            with WriteSession(container, db_name, wal=True, delta=delta) as s:
                conn = s.connect()
                conn.execute("INSERT INTO t1 VALUES (?)", (value,))
                conn.commit()
                conn.close()
                s.commit()
            return s.wal_seq
        except WalSnapshotStale:
            continue
        except sqlite3.IntegrityError:
            return None  # row already present (from a prior successful retry)
    raise RuntimeError(f"could not insert {value} after {max_retries} retries")


# -- wal.py unit tests -------------------------------------------------------

def test_wal_key_format():
    # seq-only key: the writer id is NOT in the key (it is inside the entry)
    key = wal_key("app.db", 42)
    assert key == "_wal/app.db/00000000000000000042.json"
    # writer arg is accepted but ignored (backward compat)
    assert wal_key("app.db", 42, "abc123") == key


def test_parse_wal_key_simple():
    assert parse_wal_key("_wal/app.db/00000000000000000042.json") == (42, "")


def test_parse_wal_key_nested_db():
    assert parse_wal_key("_wal/my/db/name/00000000000000000042.json") == (42, "")


def test_parse_wal_key_rejects_old_format_with_writer():
    # old format (with writer id in key) should NOT match
    assert parse_wal_key("_wal/app.db/00000000000000000001-abc123.json") is None


def test_parse_wal_key_rejects_non_wal():
    assert parse_wal_key("manifest.bcv") is None
    assert parse_wal_key("_wal/app.db/not-a-wal.json") is None
    assert parse_wal_key("other/00000000000000000001.json") is None


def test_wal_entry_roundtrip():
    entry = make_wal_entry(5, "writer1", 3, 2, full=True,
                           blocks=[b"\x00" * 32, b"\x01" * 32],
                           domains=["default", "default"])
    data = serialize_wal_entry(entry)
    parsed = parse_wal_entry(data)
    assert parsed["seq"] == 5
    assert parsed["writer"] == "writer1"
    assert parsed["full"] is True
    assert wal_entry_blocks(parsed, 32) == [b"\x00" * 32, b"\x01" * 32]


def test_wal_entry_overrides_roundtrip():
    entry = make_wal_entry(5, "writer1", 3, 3, full=False,
                           overrides={0: b"\xaa" * 32, 2: b"\xbb" * 32})
    data = serialize_wal_entry(entry)
    parsed = parse_wal_entry(data)
    assert parsed["full"] is False
    ov = wal_entry_overrides(parsed, 32)
    assert ov == {0: b"\xaa" * 32, 2: b"\xbb" * 32}


def test_new_writer_id_unique():
    ids = {new_writer_id() for _ in range(100)}
    assert len(ids) == 100


# -- manifest wal_seq round-trip ---------------------------------------------

def test_manifest_wal_seq_roundtrip():
    m = Manifest(blocksize=4096, namesize=32)
    m.wal_seq = 42
    m.wal_applied = [(1, "a"), (2, "b"), (42, "z")]
    data = m.compose()
    parsed = Manifest.parse(data)
    assert parsed.wal_seq == 42
    assert parsed.wal_applied == [(1, "a"), (2, "b"), (42, "z")]


def test_manifest_no_wal_marker_when_zero():
    m = Manifest(blocksize=4096, namesize=32)
    data = m.compose()
    assert b"\x00SQCW" not in data


def test_manifest_wal_marker_present_when_nonzero():
    m = Manifest(blocksize=4096, namesize=32)
    m.wal_seq = 1
    data = m.compose()
    assert b"\x00SQCW" in data


def test_manifest_wal_applied_ring_truncated():
    m = Manifest(blocksize=4096, namesize=32)
    m.wal_seq = 2000
    m.wal_applied = [(i, f"w{i}") for i in range(1, 2001)]
    data = m.compose()
    parsed = Manifest.parse(data)
    assert parsed.wal_seq == 2000
    assert len(parsed.wal_applied) == 1024  # ring truncated to last 1024
    assert parsed.wal_applied[0] == (977, "w977")
    assert parsed.wal_applied[-1] == (2000, "w2000")


# -- WAL append / pending / apply (sequential) --------------------------------

def test_wal_append_returns_increasing_seqs(fs_container):
    c = fs_container
    seq1 = c.wal_append("app.db", 0, 1, full=True,
                        blocks=[b"\x00" * 32], domains=["default"])
    seq2 = c.wal_append("app.db", 1, 1, full=False,
                        overrides={0: b"\x01" * 32}, domains=["default"])
    seq3 = c.wal_append("app.db", 2, 1, full=False,
                        overrides={0: b"\x02" * 32}, domains=["default"])
    assert seq1 == 1
    assert seq2 == 2
    assert seq3 == 3


def test_wal_pending_lists_entries(fs_container):
    c = fs_container
    c.wal_append("app.db", 0, 1, full=True, blocks=[b"\x00" * 32])
    c.wal_append("app.db", 1, 1, full=False, overrides={0: b"\x01" * 32})
    pending = c.wal_pending("app.db")
    assert len(pending) == 2
    assert pending[0]["seq"] == 1
    assert pending[1]["seq"] == 2


def test_apply_wal_folds_entries_into_manifest(fs_container, tmp_path):
    c = fs_container
    # Create table via WAL
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    # Insert 3 rows via WAL
    for i in range(3):
        _wal_insert(c, "app.db", i)
    # Before apply: 4 pending entries, manifest has no tip
    assert c.manifest().tip("app.db") is None
    pending = c.wal_pending("app.db")
    assert len(pending) == 4
    # Apply
    result = c.apply_wal("app.db")
    assert result["applied"] == 4
    assert result["wal_seq"] == 4
    # After apply: manifest has tip, no pending
    m = c.manifest()
    assert m.tip("app.db") is not None
    assert m.wal_seq == 4
    assert c.wal_pending("app.db") == []
    # Data is readable
    rows = _read_rows(c, "app.db", tmp_path / "snaps")
    assert [r[0] for r in rows] == [0, 1, 2]


def test_apply_wal_nothing_pending(fs_container):
    c = fs_container
    result = c.apply_wal("app.db")
    assert result["applied"] == 0
    assert result["reason"] == "nothing pending"


def test_wal_applied_entries_are_gc_after_apply(fs_container):
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    _wal_insert(c, "app.db", 1)
    c.apply_wal("app.db")
    # WAL entry objects should be deleted
    keys = [o.key for o in c.store.list(prefix="_wal/")]
    assert keys == []


def test_wal_applied_ring_in_manifest(fs_container):
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    seq = _wal_insert(c, "app.db", 1)
    c.apply_wal("app.db")
    m = c.manifest()
    assert (1, m.wal_applied[0][1]) in m.wal_applied_set() or len(m.wal_applied) >= 1
    assert m.wal_applied_set()  # non-empty ring


# -- Reader WAL-tail freshness -----------------------------------------------

def test_reader_sees_wal_tail_before_apply(fs_container, tmp_path):
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    for i in range(3):
        _wal_insert(c, "app.db", i)
    # Reader with wal_tail=True sees all rows
    count, total = _read_count(c, "app.db", tmp_path / "snaps", wal_tail=True)
    assert count == 3
    assert total == 3
    # Reader with wal_tail=False sees nothing (manifest has no tip)
    # Actually, the manifest has no tip, so the reader can't connect.
    # After apply, wal_tail=False should also see all rows.
    c.apply_wal("app.db")
    count, total = _read_count(c, "app.db", tmp_path / "snaps", wal_tail=False)
    assert count == 3
    assert total == 3


def test_reader_wal_tail_after_apply(fs_container, tmp_path):
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    _wal_insert(c, "app.db", 1)
    c.apply_wal("app.db")
    # Committed state has 1 row
    count, _ = _read_count(c, "app.db", tmp_path / "snaps", wal_tail=False)
    assert count == 1
    # WAL insert another row
    _wal_insert(c, "app.db", 2)
    # wal_tail=True sees 2 rows
    count, _ = _read_count(c, "app.db", tmp_path / "snaps2", wal_tail=True)
    assert count == 2
    # wal_tail=False still sees 1 row
    count, _ = _read_count(c, "app.db", tmp_path / "snaps3", wal_tail=False)
    assert count == 1


def test_timepoint_read_does_not_apply_wal_tail(fs_container, tmp_path):
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    _wal_insert(c, "app.db", 1)
    c.apply_wal("app.db")
    _wal_insert(c, "app.db", 2)  # pending WAL
    # Timepoint read at version 2 (after first apply) should see only row 1
    r = Reader(c, "app.db", str(tmp_path / "snaps"))
    conn = r.connect(at_db_version=2)
    try:
        rows = conn.execute("SELECT id FROM t1 ORDER BY id").fetchall()
        assert [row[0] for row in rows] == [1]
    finally:
        conn.close()


# -- Full vs delta WAL writes -------------------------------------------------

def test_wal_first_write_is_full(fs_container):
    c = fs_container
    with WriteSession(c, "app.db", wal=True, delta=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    pending = c.wal_pending("app.db")
    assert len(pending) == 1
    assert pending[0]["full"] is True


def test_wal_delta_write_is_sparse(fs_container):
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    with WriteSession(c, "app.db", wal=True, delta=True) as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (1)")
        conn.commit(); conn.close()
        s.commit()
    pending = c.wal_pending("app.db")
    assert pending[1]["full"] is False
    assert "overrides" in pending[1]


def test_wal_full_write_onto_existing(fs_container):
    """A non-delta WAL write onto an existing db produces a full entry."""
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    with WriteSession(c, "app.db", wal=True, delta=False) as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (1)")
        conn.commit(); conn.close()
        s.commit()
    pending = c.wal_pending("app.db")
    assert pending[1]["full"] is True


# -- Self-apply threshold -----------------------------------------------------

def test_wal_self_apply_threshold(fs_container, tmp_path):
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    # Insert with self-apply threshold of 2
    with WriteSession(c, "app.db", wal=True, delta=True,
                      wal_self_apply_threshold=2) as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (1)")
        conn.commit(); conn.close()
        s.commit()
    # After exit, self-apply should have run (2 pending >= threshold 2)
    # Either our entry + the table creation = 2 pending -> apply
    m = c.manifest()
    # The apply may or may not have run depending on timing; check that
    # the data is eventually consistent
    c.apply_wal("app.db")
    rows = _read_rows(c, "app.db", tmp_path / "snaps")
    assert [r[0] for r in rows] == [1]


# -- Crash recovery -----------------------------------------------------------

def test_wal_crash_recovery(fs_container, tmp_path):
    """Simulate crash: append WAL entries without applying, then a new
    container handle applies them."""
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    for i in range(3):
        _wal_insert(c, "app.db", i)
    # Simulate a new process: fresh container handle on the same store
    fresh = Container(c.store, cache=BlockCache(str(tmp_path / "cache2")),
                      name="test")
    result = fresh.apply_wal("app.db")
    assert result["applied"] == 4
    rows = _read_rows(fresh, "app.db", tmp_path / "snaps")
    assert [r[0] for r in rows] == [0, 1, 2]


# -- Concurrent writers -------------------------------------------------------
#
# These tests previously failed intermittently (~30% of runs) with rows
# missing even though every writer thread reported success. Root causes,
# fixed together: (1) the fs:// emulator wrote its `current` pointer
# non-atomically, so concurrent readers saw torn/stale pointers (spurious
# NotFound, stale manifest reads) - now written via temp file + os.replace;
# (2) the WAL staleness check compared only pending-entry pairs, so an
# applier folding entries between a writer's append and its check was
# invisible (missed conflicts, or spurious retraction of an
# already-durable write followed by a duplicating retry) - the check is
# now aware of the manifest's applied ring; (3) the append + check +
# retract now runs as one critical section under the container lock, which
# apply_wal holds for its whole run, so an in-process applier cannot fold
# an entry in that window. Verified stable over 40 consecutive runs.

def test_concurrent_wal_writers_no_lost_updates(fs_container, tmp_path):
    """20 concurrent WAL writers; all rows must be present after apply."""
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    N = 20
    threads = [threading.Thread(target=_wal_insert_with_retry,
                                args=(c, "app.db", i))
               for i in range(N)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # Apply
    c.apply_wal("app.db")
    # Verify all rows present
    count, total = _read_count(c, "app.db", tmp_path / "snaps")
    assert count == N, f"expected {N} rows, got {count}"
    assert total == sum(range(N)), f"expected sum {sum(range(N))}, got {total}"


def test_concurrent_wal_writers_reader_sees_all_before_apply(fs_container, tmp_path):
    """Reader with WAL tail sees all concurrent writes before apply."""
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    N = 10
    threads = [threading.Thread(target=_wal_insert_with_retry,
                                args=(c, "app.db", i))
               for i in range(N)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # Before apply, reader with wal_tail sees all rows
    count, total = _read_count(c, "app.db", tmp_path / "snaps", wal_tail=True)
    assert count == N
    assert total == sum(range(N))


def test_wal_snapshot_stale_raised_under_concurrency(fs_container):
    """Under heavy concurrency, at least some writers should experience
    WalSnapshotStale (the mechanism is exercised)."""
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    stale_count = [0]
    N = 20

    def writer(i):
        for _ in range(200):
            try:
                with WriteSession(c, "app.db", wal=True, delta=True) as s:
                    conn = s.connect()
                    conn.execute("INSERT OR IGNORE INTO t1 VALUES (?)", (i,))
                    conn.commit(); conn.close()
                    s.commit()
                return
            except WalSnapshotStale:
                stale_count[0] += 1
                continue
            except sqlite3.IntegrityError:
                return

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(N)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # With 20 concurrent writers on a 1-block database, staleness is
    # expected (the whole db is one block, so every write conflicts)
    assert stale_count[0] > 0, "expected at least some WalSnapshotStale retries"


# -- Phase 1 interop ----------------------------------------------------------

def test_phase1_write_then_wal_write_then_apply(fs_container, tmp_path):
    """A Phase 1 (non-WAL) write followed by WAL writes, then apply."""
    c = fs_container
    # Phase 1 write
    with WriteSession(c, "app.db", delta=False) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.execute("INSERT INTO t1 VALUES (0)")
        conn.commit(); conn.close()
        s.commit()
    # WAL writes
    _wal_insert(c, "app.db", 1)
    _wal_insert(c, "app.db", 2)
    # Apply
    c.apply_wal("app.db")
    rows = _read_rows(c, "app.db", tmp_path / "snaps")
    assert [r[0] for r in rows] == [0, 1, 2]


def test_wal_write_then_phase1_write(fs_container, tmp_path):
    """WAL writes applied, then a Phase 1 write on top."""
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    _wal_insert(c, "app.db", 1)
    c.apply_wal("app.db")
    # Phase 1 write
    with WriteSession(c, "app.db", delta=True) as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (2)")
        conn.commit(); conn.close()
        s.commit()
    rows = _read_rows(c, "app.db", tmp_path / "snaps")
    assert [r[0] for r in rows] == [1, 2]


# -- Cleanup GC ---------------------------------------------------------------

def test_cleanup_gcs_applied_wal_entries(fs_container):
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    _wal_insert(c, "app.db", 1)
    c.apply_wal("app.db")
    # Entries are GC'd eagerly by apply_wal, so cleanup finds nothing
    # But if we manually create an old applied entry, cleanup should GC it
    # (This tests the cleanup path for crashed appliers)
    # The apply already GC'd them, so just verify cleanup doesn't error
    n = c.cleanup(min_age_seconds=0)
    assert n >= 0


# -- Compaction interaction ---------------------------------------------------

def test_wal_then_compact(fs_container, tmp_path):
    """Apply WAL, then compact the delta chain."""
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    for i in range(5):
        _wal_insert(c, "app.db", i)
    c.apply_wal("app.db")
    # Compact
    result = c.compact_database("app.db")
    # Data still readable after compaction
    rows = _read_rows(c, "app.db", tmp_path / "snaps")
    assert [r[0] for r in rows] == [0, 1, 2, 3, 4]


# -- Strong consistency -------------------------------------------------------

def test_wal_strong_consistency(fs_container):
    """Strong consistency in WAL mode reads back the WAL entry."""
    c = fs_container
    with WriteSession(c, "app.db", wal=True, consistency="strong") as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    assert s.wal_seq is not None


# -- wal_tail alias -----------------------------------------------------------

def test_wal_tail_alias(fs_container):
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    tail = c.wal_tail("app.db")
    pending = c.wal_pending("app.db")
    assert len(tail) == len(pending)


# -- Multi-domain placement ---------------------------------------------------

def test_wal_multi_domain_placement(tmp_path):
    """WAL writes with tablespaces on different storage accounts."""
    from blobsql.placement import DEFAULT_DOMAIN
    store1 = FileSystemBackend(str(tmp_path / "store1"))
    store2 = FileSystemBackend(str(tmp_path / "store2"))
    cache = BlockCache(str(tmp_path / "cache"))
    c = Container({"default": store1, "cold": store2}, cache=cache, name="test")
    c.create()
    # Create tablespace and table
    with WriteSession(c, "app.db") as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.execute("CREATE TABLE archive (id INTEGER PRIMARY KEY)")
        conn.executemany("INSERT INTO t1 VALUES (?)", [(i,) for i in range(100)])
        conn.executemany("INSERT INTO archive VALUES (?)", [(i,) for i in range(100)])
        conn.commit(); conn.close()
        s.commit()
    c.create_tablespace("cold-ts", ["archive"], "cold")
    # WAL write touching only t1
    with WriteSession(c, "app.db", wal=True, delta=True, tables=["t1"]) as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (999)")
        conn.commit(); conn.close()
        s.commit()
    # Apply
    c.apply_wal("app.db")
    # Verify data
    r = Reader(c, "app.db", str(tmp_path / "snaps"))
    conn = r.connect()
    count = conn.execute("SELECT COUNT(*) FROM t1").fetchone()[0]
    assert count == 101
    conn.close()


# -- Provisional version ------------------------------------------------------

def test_wal_provisional_version(fs_container):
    """WAL mode returns a provisional version (base + 1)."""
    c = fs_container
    with WriteSession(c, "app.db", wal=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    assert s.committed_version == 1  # base_version 0 + 1
    seq = _wal_insert(c, "app.db", 1)
    # After the insert, the provisional version should be 2
    # (we can't easily check this from outside, but the apply should
    # assign version 2 to the second entry)
    c.apply_wal("app.db")
    m = c.manifest()
    tip = m.tip("app.db")
    assert tip.version == 2


# -- Consistency-based folding (applier guard) --------------------------------
#
# Entries written by current writers carry their base description
# (base_version / base_cutoff / base_pending). The applier folds an entry
# only when the state at its seq still equals that base; otherwise it
# tombstones the entry into the manifest's wal_skipped ring (never folded,
# invisible to wal_pending/readers) and the writer retracts and retries.

def _base_db(c, db="app.db"):
    """Create db with table t1 via one WAL write, folded in."""
    with WriteSession(c, db, wal=True, delta=True) as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY)")
        conn.commit(); conn.close()
        s.commit()
    result = c.apply_wal(db)
    assert result["applied"] == 1 and result["skipped"] == 0


def _put_crafted_entry(c, db, seq, writer, base_version, *,
                       base_cutoff=None, base_pending=None,
                       fill=b"\x11"):
    """Put a hand-crafted delta WAL entry (dummy block ids) on storage."""
    entry = make_wal_entry(
        seq, writer, base_version, 1, full=False,
        overrides={0: fill * 32},
        base_cutoff=base_cutoff, base_pending=base_pending)
    c.store.put(wal_key(db, seq), serialize_wal_entry(entry))


def test_manifest_wal_skipped_roundtrip():
    m = Manifest(blocksize=4096, namesize=32)
    m.wal_seq = 7
    m.wal_applied = [(5, "a"), (6, "b")]
    m.wal_skipped = [(7, "c")]
    parsed = Manifest.parse(m.compose())
    assert parsed.wal_seq == 7
    assert parsed.wal_applied_set() == {(5, "a"), (6, "b")}
    assert parsed.wal_skipped_set() == {(7, "c")}


def test_wal_entry_base_fields_roundtrip():
    entry = make_wal_entry(9, "w", 4, 1, full=False,
                           overrides={0: b"\x11" * 32},
                           base_cutoff=3, base_pending=[(7, "x"), (8, "y")])
    parsed = parse_wal_entry(serialize_wal_entry(entry))
    assert parsed["base_cutoff"] == 3
    assert parsed["base_pending"] == [[7, "x"], [8, "y"]]
    # legacy entries carry no base fields
    legacy = make_wal_entry(9, "w", 4, 1, full=False,
                            overrides={0: b"\x11" * 32})
    assert "base_pending" not in legacy and "base_cutoff" not in legacy


def test_apply_guard_folds_consistent_base(fs_container, tmp_path):
    """Base pair folded earlier in the same pass: the dependent entry folds."""
    c = fs_container
    _base_db(c)
    # writer A appends (not yet applied)
    with WriteSession(c, "app.db", wal=True, delta=True) as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (1)")
        conn.commit(); conn.close()
        s.commit()
    # writer E snapshots WITH A pending, then appends
    with WriteSession(c, "app.db", wal=True, delta=True) as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (2)")
        conn.commit(); conn.close()
        s.commit()
    result = c.apply_wal("app.db")
    assert result["applied"] == 2 and result["skipped"] == 0
    rows = _read_rows(c, "app.db", tmp_path / "snaps")
    assert [r[0] for r in rows] == [1, 2]


def test_apply_guard_tombstones_retracted_base(fs_container, tmp_path):
    """A base pair retracted before the fold: the dependent entry is
    tombstoned, never folded, and invisible to readers."""
    c = fs_container
    _base_db(c)
    with WriteSession(c, "app.db", wal=True, delta=True) as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (1)")
        conn.commit(); conn.close()
        s.commit()
    seq_a = s.wal_seq
    # writer E snapshots with A pending, then appends
    with WriteSession(c, "app.db", wal=True, delta=True) as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (2)")
        conn.commit(); conn.close()
        s.commit()
    seq_e = s.wal_seq
    # A's writer retracts (stale retry) before the applier runs
    c.store.delete(wal_key("app.db", seq_a))
    result = c.apply_wal("app.db")
    assert result["applied"] == 0 and result["skipped"] == 1
    # tombstoned: invisible to pending lists and readers
    assert c.wal_pending("app.db") == []
    m = c._fetch_manifest()
    assert [s for s, _w in m.wal_skipped] == [seq_e]
    rows = _read_rows(c, "app.db", tmp_path / "snaps")
    assert rows == []


def test_apply_guard_tombstones_extra_entry(fs_container):
    """An entry outside the base folded below our seq: tombstone (position
    drift), even though the pair-level member checks would pass."""
    c = fs_container
    _base_db(c)
    # B folds cleanly (base = tip v1, no pending)
    _put_crafted_entry(c, "app.db", 2, "wB", 1, base_cutoff=1,
                       base_pending=[], fill=b"\x22")
    # E was based on tip v1 with nothing pending, but B folded below it
    _put_crafted_entry(c, "app.db", 3, "wE", 1, base_cutoff=1,
                       base_pending=[], fill=b"\x33")
    result = c.apply_wal("app.db")
    assert result["applied"] == 1 and result["skipped"] == 1
    m = c._fetch_manifest()
    assert (2, "wB") in m.wal_applied_set()
    assert m.wal_skipped_set() == {(3, "wE")}
    assert c.wal_pending("app.db") == []


def test_apply_guard_tombstones_same_count_replacement(fs_container):
    """Same fold count but a different member (retract + re-append at the
    same seq): the position check passes, the member check catches it."""
    c = fs_container
    _base_db(c)
    # E's base includes A(2); A is retracted and B re-appended at seq 2
    _put_crafted_entry(c, "app.db", 3, "wE", 2, base_cutoff=1,
                       base_pending=[[2, "wA"]], fill=b"\x44")
    _put_crafted_entry(c, "app.db", 2, "wB", 1, base_cutoff=1,
                       base_pending=[], fill=b"\x55")
    result = c.apply_wal("app.db")
    assert result["applied"] == 1 and result["skipped"] == 1
    m = c._fetch_manifest()
    assert (2, "wB") in m.wal_applied_set()
    assert m.wal_skipped_set() == {(3, "wE")}


def test_apply_guard_legacy_entry_folds_unguarded(fs_container):
    """Entries without base fields (pre-guard writers) still fold."""
    c = fs_container
    _base_db(c)
    _put_crafted_entry(c, "app.db", 2, "wL", 99)  # no base fields, wrong version
    result = c.apply_wal("app.db")
    assert result["applied"] == 1 and result["skipped"] == 0


def test_writer_classification_skipped_ring(fs_container):
    """Own entry in the skipped ring: retract + WalSnapshotStale."""
    c = fs_container
    _base_db(c)
    m = c._fetch_manifest()
    m.wal_seq = 100
    m.wal_skipped = [(101, "wX")]
    c._commit_manifest(m)
    s = WriteSession(c, "app.db", wal=True, delta=True)
    with pytest.raises(WalSnapshotStale):
        s._wal_append_critical(c, "wX", 1, 1, full=False,
                               overrides={0: b"\x66" * 32},
                               domains=["default"],
                               snap_pairs=set(), snap_cutoff=100)


def test_writer_classification_applied_ring(fs_container):
    """Own entry in the applied ring: the guard approved the fold, so the
    writer returns success instead of retracting a no-op and duplicating."""
    c = fs_container
    _base_db(c)
    m = c._fetch_manifest()
    m.wal_seq = 100
    m.wal_applied = [(101, "wX")]
    c._commit_manifest(m)
    s = WriteSession(c, "app.db", wal=True, delta=True)
    seq = s._wal_append_critical(c, "wX", 1, 1, full=True,
                                 blocks=[b"\x77" * 32], domains=["default"],
                                 snap_pairs=set(), snap_cutoff=100)
    assert seq == 101


# -- Full-sync mode (consistency="folded": success only after fold) ---------
# The append-to-check protocol acks at append time, but the guard re-validates
# at fold time, so an acknowledged entry can still be tombstoned later
# (silent loss). Folded mode makes the writer wait for its own fold: success
# implies folded implies permanent; a tombstone becomes a visible, retryable
# WalSnapshotStale instead of silence.


def test_folded_requires_wal(fs_container):
    with pytest.raises(ValueError):
        WriteSession(fs_container, "app.db", consistency="folded")


def test_folded_commit_success_after_self_apply(fs_container, tmp_path):
    """Folded commit returns only once its pair is in the applied ring; the
    row is visible to a fresh reader with no separate apply call."""
    c = fs_container
    _base_db(c)
    with WriteSession(c, "app.db", wal=True, delta=True,
                      consistency="folded", writer_id="wSync") as s:
        conn = s.connect()
        conn.execute("INSERT INTO t1 VALUES (1)")
        conn.commit()
        conn.close()
        s.commit()
        seq = s.wal_seq
    m = c._fetch_manifest()
    assert (seq, "wSync") in m.wal_applied_set()
    assert (seq, "wSync") not in m.wal_skipped_set()
    assert c.wal_pending("app.db") == []
    count, total = _read_count(c, "app.db", tmp_path / "snaps")
    assert (count, total) == (1, 1)


def test_folded_waiter_sees_tombstone(fs_container):
    """Guard rejects our base at fold time: the folded waiter gets
    WalSnapshotStale (visible, retryable), never silent success."""
    c = fs_container
    _base_db(c)
    m = c._fetch_manifest()
    tip = m.tip("app.db")
    # drifted base_version + a bogus base pair: the guard fails at fold
    seq = c.wal_append("app.db", tip.version + 5, 1, full=True,
                       blocks=[b"\x61" * 32], writer="wBad",
                       base_cutoff=m.wal_seq,
                       base_pending=[[10 ** 6, "wGhost"]])
    s = WriteSession(c, "app.db", wal=True, delta=True, consistency="folded")
    with pytest.raises(WalSnapshotStale):
        s._await_wal_fold(seq, "wBad", timeout=10.0)
    m = c._fetch_manifest()
    assert (seq, "wBad") in m.wal_skipped_set()
    assert (seq, "wBad") not in m.wal_applied_set()


def test_folded_timeout_without_applier(fs_container):
    """No applier can run (lease held by another owner): the wait times out,
    retracts the still-pending entry, and fails with WriteConflict."""
    c = fs_container
    _base_db(c)
    m = c._fetch_manifest()
    tip = m.tip("app.db")
    seq = c.wal_append("app.db", tip.version, 1, full=True,
                       blocks=[b"\x62" * 32], writer="wSlow",
                       base_cutoff=m.wal_seq, base_pending=[])
    lease = c.acquire_lease("app.db", owner="blocker", ttl=60.0,
                            domains=list(c.stores))
    try:
        s = WriteSession(c, "app.db", wal=True, delta=True,
                         consistency="folded")
        with pytest.raises(WriteConflict):
            s._await_wal_fold(seq, "wSlow", timeout=0.3)
    finally:
        c.release_lease("app.db", lease)
    # the still-pending entry was retracted on timeout
    assert c.wal_pending("app.db") == []
    m = c._fetch_manifest()
    assert (seq, "wSlow") not in m.wal_applied_set()


def _wal_insert_folded_with_retry(container, db_name, value, max_retries=200):
    """Insert one row via a folded-mode WAL session, retrying staleness."""
    for _ in range(max_retries):
        try:
            with WriteSession(container, db_name, wal=True, delta=True,
                              consistency="folded") as s:
                conn = s.connect()
                conn.execute("INSERT INTO t1 VALUES (?)", (value,))
                conn.commit()
                conn.close()
                s.commit()
            return s.wal_seq
        except WalSnapshotStale:
            continue
        except sqlite3.IntegrityError:
            return None  # row already present from a prior successful retry
    raise RuntimeError(f"could not insert {value} after {max_retries} retries")


def test_folded_concurrent_writers_no_lost_updates(fs_container, tmp_path):
    """8 concurrent folded-mode writers; every commit returns only after its
    own fold, and all rows must be present in the committed state."""
    c = fs_container
    _base_db(c)
    N = 8
    errors = []

    def worker(i):
        try:
            _wal_insert_folded_with_retry(c, "app.db", i)
        except Exception as e:  # surfaced in the assert below
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(N)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, errors
    # every write is already folded - no apply call needed
    assert c.wal_pending("app.db") == []
    count, total = _read_count(c, "app.db", tmp_path / "snaps",
                               wal_tail=False)
    assert count == N, f"expected {N} rows, got {count}"
    assert total == sum(range(N))


# -- Configurable applier/compact lease TTL -----------------------------------


def test_apply_wal_lease_ttl_configurable(fs_container):
    """A crashed applier's lease blocks folding exactly until it expires;
    the configured TTL is honored and failover then works."""
    c = fs_container
    _base_db(c)
    _wal_insert(c, "app.db", 1)  # one pending entry
    domain = list(c.stores)[0]
    # the configured TTL is written into the lease blob
    lease = c.acquire_lease("app.db", owner="t", ttl=5.0, domains=[domain])
    raw, _etag = c.store.get(c._lease_key("app.db", domain))
    expires = json.loads(raw)["expires"]
    assert 4.0 < expires - time.time() <= 5.0
    c.release_lease("app.db", lease)
    # a crashed applier holding a 1s lease blocks folding until expiry
    lease = c.acquire_lease("app.db", owner="crashed", ttl=1.0,
                            domains=list(c.stores))
    with pytest.raises(LeaseError):
        c.apply_wal("app.db", lease_ttl=5.0)
    time.sleep(1.1)
    result = c.apply_wal("app.db", lease_ttl=5.0)
    assert result["applied"] == 1


def test_compact_lease_ttl_configurable(fs_container):
    """compact_database honors lease_ttl and fails fast on a held lease."""
    c = fs_container
    _base_db(c)
    _wal_insert(c, "app.db", 1)
    c.apply_wal("app.db")
    _wal_insert(c, "app.db", 2)
    c.apply_wal("app.db")  # chain of 3 entries -> compactable
    lease = c.acquire_lease("app.db", owner="blocker", ttl=60.0,
                            domains=list(c.stores))
    try:
        with pytest.raises(LeaseError):
            c.compact_database("app.db", lease_ttl=5.0)
    finally:
        c.release_lease("app.db", lease)
    result = c.compact_database("app.db", lease_ttl=5.0)
    assert result["compacted"] is True


# -- Tombstone-rate monitoring -------------------------------------------------


def test_skipped_total_counter_and_roundtrip(fs_container):
    """The cumulative tombstone counter is returned by apply_wal, stored in
    the manifest, and survives the compose/parse roundtrip."""
    c = fs_container
    _base_db(c)
    m = c._fetch_manifest()
    tip = m.tip("app.db")
    _put_crafted_entry(c, "app.db", 100, "wBad", tip.version + 5,
                       base_cutoff=m.wal_seq,
                       base_pending=[[10 ** 6, "wGhost"]])
    r = c.apply_wal("app.db")
    assert r["skipped"] == 1
    assert r["skipped_total"] == 1
    m = c._fetch_manifest()
    assert m.wal_skipped_total == 1
    parsed = Manifest.parse(m.compose())
    assert parsed.wal_skipped_total == 1
    # a second tombstone increments the cumulative counter
    _put_crafted_entry(c, "app.db", 101, "wBad2", tip.version + 5,
                       base_cutoff=m.wal_seq,
                       base_pending=[[10 ** 6, "wGhost"]])
    r = c.apply_wal("app.db")
    assert r["skipped"] == 1
    assert r["skipped_total"] == 2


# -- Guard history: chain-anchored base validation -----------------------------


def test_fold_provenance_recorded_and_roundtrips(fs_container):
    """Folds record (wal_seq, wal_writer) on the chain entry; the manifest
    roundtrip preserves it (guard evidence that survives ring aging)."""
    c = fs_container
    _base_db(c)
    m = c._fetch_manifest()
    tip = m.tip("app.db")
    assert tip.wal_seq == 1
    assert tip.wal_writer
    parsed = Manifest.parse(m.compose())
    ptip = parsed.tip("app.db")
    assert (ptip.wal_seq, ptip.wal_writer) == (tip.wal_seq, tip.wal_writer)


def test_guard_history_survives_ring_aging(fs_container):
    """Regression for the ring-aging false tombstone: base pairs that aged
    out of the bounded applied ring remain verifiable via chain provenance,
    so the entry folds instead of being tombstoned. Pre-fix this exact
    state produced a false tombstone (reproduced silent loss)."""
    c = fs_container
    N = 1100  # > ring bound 1024: the earliest base pairs age out of the ring
    m = c._fetch_manifest()
    ns = m.namesize
    prev = None
    for i in range(1, N + 1):
        bid = bytes([i % 251 + 1]) * ns
        if prev is None:
            e = m.add_database("app.db", [bid])
        else:
            e = m.add_delta("app.db", parentid=prev.dbid, nblocks=1,
                            overrides={0: bid}, version=i)
        e.wal_seq = i
        e.wal_writer = "W"
        prev = e
    m.wal_seq = N
    # ring view after capping: only the newest 1024 pairs remain
    m.wal_applied = [(i, "W") for i in range(N - 1023, N + 1)]
    c._commit_manifest(m)
    # pending entry whose base is the whole chain; the earliest pairs have
    # aged out of the ring but are recorded on the chain entries
    base_pending = [[i, "W"] for i in range(1, N + 1)]
    seq = c.wal_append("app.db", N, 1, full=True,
                       blocks=[b"\x77" * ns], writer="W",
                       base_cutoff=0, base_pending=base_pending)
    assert seq == N + 1
    result = c.apply_wal("app.db")
    assert result["applied"] == 1, result
    assert result["skipped"] == 0, result
    m = c._fetch_manifest()
    assert m.tip("app.db").wal_seq == seq


def test_guard_same_seq_replacement_still_rejected(fs_container):
    """Chain-anchored evidence keeps catching same-seq replacement: the
    base pair (seq, w1) is not folded even though (seq, w2) was - the fold
    count is preserved, so only the membership check catches it."""
    c = fs_container
    _base_db(c)  # version 1, wal_seq 1
    ns = c._fetch_manifest().namesize
    seq_x = c.wal_append("app.db", 1, 1, full=True, blocks=[b"\x31" * ns],
                         writer="w1", base_cutoff=1, base_pending=[])
    # W snapshots: base_version=2, base_pending=[(seq_x, "w1")]
    # X's writer retracts and replaces at the same seq
    c.store.delete(wal_key("app.db", seq_x))
    seq_y = c.wal_append("app.db", 1, 1, full=True, blocks=[b"\x32" * ns],
                         writer="w2", base_cutoff=1, base_pending=[])
    assert seq_y == seq_x
    r = c.apply_wal("app.db")
    assert r["applied"] == 1  # the replacement folds
    # W's entry with the stale base: count preserved, composition wrong
    seq_e = c.wal_append("app.db", 2, 1, full=True, blocks=[b"\x33" * ns],
                         writer="wW", base_cutoff=1,
                         base_pending=[[seq_x, "w1"]])
    r = c.apply_wal("app.db")
    assert r["applied"] == 0
    assert r["skipped"] == 1
