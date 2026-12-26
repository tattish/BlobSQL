"""Tests for delta writes, serverless compaction, and timepoint reads."""

import sqlite3

import pytest

from blobsql.cache import BlockCache
from blobsql.engine import Container, LeaseError
from blobsql.manifest import MANIFEST_FILE
from blobsql.reader import Reader
from blobsql.writer import WriteSession
from conftest import ALL_BACKENDS, make_store


@pytest.fixture(params=ALL_BACKENDS)
def small_container(request, tmp_path, s3_server, az_server, gcs_server):
    """Container with 4 KiB blocks so small databases span many blocks."""
    store = make_store(request.param, tmp_path, s3_server, az_server, gcs_server)
    c = Container(store, cache=BlockCache(str(tmp_path / "cache")), name="test")
    c.create(blocksize=4096)
    return c


def _count(container, db, snapdir, at_version=None, at_manifest=None):
    reader = Reader(container, db, str(snapdir))
    conn = reader.connect(at_db_version=at_version,
                          at_manifest_version=at_manifest)
    try:
        return conn.execute("SELECT COUNT(*) FROM t").fetchone()[0]
    finally:
        conn.close()


def _write(container, db, rows, delta=False):
    with WriteSession(container, db, delta=delta) as s:
        conn = s.connect()
        if conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE name='t'").fetchone()[0] == 0:
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        conn.executemany("INSERT INTO t(v) VALUES (?)", [(f"v{i}",) for i in rows])
        conn.commit()
        conn.close()
        return s.commit()


def test_delta_write_appends_layer(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(500), delta=False)
    v2 = _write(container, "app.db", [1000], delta=True)
    v3 = _write(container, "app.db", [2000], delta=True)
    assert (v2, v3) == (2, 3)
    manifest = container.poll()
    entries = manifest.entries("app.db")
    assert len(entries) == 3
    base, d1, d2 = entries
    assert base.parentid == 0
    assert d1.parentid == base.dbid
    assert d2.parentid == d1.dbid
    # delta layers are sparse: few overrides over many blocks
    assert len(d1.blocks) > 2
    assert 0 < len(d1.overrides) < len(d1.blocks)
    # tip resolves to all rows
    assert _count(container, "app.db", tmp_path / "s") == 502


def test_delta_layer_sparse_size(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(2000))
    nblocks_before = len(container.poll().entries("app.db")[0].blocks)
    _write(container, "app.db", [999], delta=True)
    d = container.poll().entries("app.db")[1]
    assert nblocks_before > 5
    assert 0 < len(d.overrides) <= 3  # one row change touches few 4KiB blocks
    assert len(d.blocks) == nblocks_before


def test_timepoint_read_by_db_version(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(100))
    _write(container, "app.db", [100], delta=True)
    _write(container, "app.db", [200], delta=True)
    assert _count(container, "app.db", tmp_path / "s", at_version=1) == 100
    assert _count(container, "app.db", tmp_path / "s", at_version=2) == 101
    assert _count(container, "app.db", tmp_path / "s", at_version=3) == 102
    assert _count(container, "app.db", tmp_path / "s") == 102


def test_timepoint_read_by_manifest_version(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(100))
    m1 = container.poll()
    vid1 = m1.version_id
    assert vid1
    _write(container, "app.db", [100], delta=True)
    assert _count(container, "app.db", tmp_path / "s",
                  at_manifest=vid1) == 100
    assert _count(container, "app.db", tmp_path / "s") == 101


def test_compaction_at_tip(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(100))
    _write(container, "app.db", [100], delta=True)
    _write(container, "app.db", [200], delta=True)
    _write(container, "app.db", [300], delta=True)

    n_objects_before = len(container.store.list())
    result = container.compact_database("app.db")
    assert result["compacted"] is True
    assert result["retired_entries"] == 4  # base + 3 layers replaced
    assert result["reparented_layers"] == 0

    manifest = container.poll()
    entries = manifest.entries("app.db")
    assert len(entries) == 1
    assert entries[0].parentid == 0  # single full base
    assert entries[0].version == 4    # timepoint preserved
    # compaction moved no block data: object count grew only by the manifest
    n_objects_after = len(container.store.list())
    assert n_objects_after <= n_objects_before + 1
    # the tip timepoint reads unchanged; older history is reclaimed
    assert _count(container, "app.db", tmp_path / "s", at_version=4) == 103
    assert _count(container, "app.db", tmp_path / "s") == 103
    for v in (1, 2, 3):
        with pytest.raises(KeyError):
            _count(container, "app.db", tmp_path / "s", at_version=v)


def test_compaction_mid_chain_preserves_newer_layers(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(100))          # v1 base
    _write(container, "app.db", [100], delta=True)   # v2
    _write(container, "app.db", [200], delta=True)   # v3
    _write(container, "app.db", [300], delta=True)   # v4

    result = container.compact_database("app.db", at_version=2)
    assert result["compacted"] is True
    assert result["version"] == 2
    assert result["reparented_layers"] == 2  # v3, v4 re-parented

    manifest = container.poll()
    entries = manifest.entries("app.db")
    assert [e.version for e in entries] == [2, 3, 4]
    base = entries[0]
    assert base.parentid == 0
    assert entries[1].parentid == base.dbid
    assert entries[2].parentid == base.dbid
    # every timepoint still reads correctly
    for v, expected in [(2, 101), (3, 102), (4, 103)]:
        assert _count(container, "app.db", tmp_path / "s", at_version=v) == expected
    # v1 no longer exists as a live timepoint (compaction point)
    with pytest.raises(KeyError):
        _count(container, "app.db", tmp_path / "s", at_version=1)


def test_compaction_noop_on_single_base(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(100))
    result = container.compact_database("app.db")
    assert result["compacted"] is False
    assert result["reason"] == "already a single base"


def test_compaction_releases_lease(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(100))
    _write(container, "app.db", [100], delta=True)
    container.compact_database("app.db")
    # lease released: a normal write session can proceed immediately
    _write(container, "app.db", [200], delta=True)
    assert _count(container, "app.db", tmp_path / "s") == 102


def test_compaction_while_writer_holds_lease_fails(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(100))
    _write(container, "app.db", [100], delta=True)
    lease = container.acquire_lease("app.db", ttl=60)
    try:
        with pytest.raises(LeaseError):
            container.compact_database("app.db")
    finally:
        container.release_lease("app.db", lease)


def test_compaction_unreferenced_blocks_reclaimed_by_cleanup(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(100))
    _write(container, "app.db", [100], delta=True)
    _write(container, "app.db", [200], delta=True)
    container.compact_database("app.db")
    n = container.cleanup(min_age_seconds=0)
    assert n > 0
    # after cleanup, reads at all timepoints still work (blocks of live
    # versions were never unreferenced)
    assert _count(container, "app.db", tmp_path / "s", at_version=3) == 102


def test_full_write_after_deltas_replaces_chain(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(100))
    _write(container, "app.db", [100], delta=True)
    _write(container, "app.db", [200])  # full write
    entries = container.poll().entries("app.db")
    # full write replaces the tip's block list in place (same dbid)
    assert len(entries) == 2
    assert _count(container, "app.db", tmp_path / "s") == 102
    assert _count(container, "app.db", tmp_path / "s", at_version=1) == 100


def test_history(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(2000))
    _write(container, "app.db", [1], delta=True)
    _write(container, "app.db", [2], delta=True)
    hist = container.history("app.db")
    assert [h["version"] for h in hist] == [1, 2, 3]
    assert hist[0]["nchanged"] == hist[0]["nblocks"]  # base: full
    assert 0 < hist[1]["nchanged"] < hist[1]["nblocks"]  # delta: sparse


def test_delete_database_with_chain(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(100))
    _write(container, "app.db", [100], delta=True)
    unreferenced = container.delete_database("app.db")
    assert container.list_databases() == []
    assert unreferenced  # some blocks became unreferenced
    container.cleanup(min_age_seconds=0)
    keys = {o.key for o in container.store.list()}
    from blobsql.manifest import blockid_to_hex
    for b in unreferenced:
        assert blockid_to_hex(b) not in keys


def test_manifest_versions_accumulate(small_container, tmp_path):
    container = small_container
    _write(container, "app.db", range(10))
    _write(container, "app.db", [1], delta=True)
    _write(container, "app.db", [2], delta=True)
    versions = [v for v in container.store.list_versions()
                if v.key == MANIFEST_FILE]
    # one immutable manifest version per commit: create + 3 writes
    assert len(versions) == 4
    # each historical manifest is readable and parses
    for v in versions:
        m = container.poll_at(v.version_id)
        assert m.version_id == v.version_id
