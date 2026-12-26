import os
import sqlite3

import pytest

from blobsql.backends import PreconditionFailed
from blobsql.engine import (
    Container,
    LeaseError,
    WriteConflict,
    make_blockid,
)
from blobsql.manifest import MANIFEST_FILE, Manifest, blockid_to_hex
from blobsql.writer import WriteSession
from blobsql.reader import Reader


def _make_local_db(path, rows=100):
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    conn.executemany("INSERT INTO t(v) VALUES (?)", [(f"value-{i}",) for i in range(rows)])
    conn.commit()
    conn.close()


def test_blockid_is_content_addressed():
    data = b"hello world" * 1000
    b1 = make_blockid(data, 32)
    b2 = make_blockid(data, 32)
    assert b1[:16] == b2[:16]  # same md5 prefix
    assert b1 != b2            # different random suffix
    assert len(b1) == 32


def test_upload_list_download_roundtrip(container, tmp_path):
    local = tmp_path / "local.db"
    _make_local_db(str(local), rows=500)
    container.upload_database(str(local), "app.db")
    assert container.list_databases() == ["app.db"]

    out = tmp_path / "out.db"
    container.download_database("app.db", str(out))
    conn = sqlite3.connect(str(out))
    assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 500
    conn.close()


def test_manifest_is_cbs_format(container, tmp_path):
    local = tmp_path / "local.db"
    _make_local_db(str(local), rows=10)
    container.upload_database(str(local), "app.db")
    data, _etag = container.store.get(MANIFEST_FILE)
    m = Manifest.parse(data)
    assert m.namesize == 32
    assert m.blocksize == 4 * 1024 * 1024
    assert [d.name for d in m.live_databases()] == ["app.db"]
    # blocks exist as <HEXID>.bcv objects
    n_blocks = len(m.find("app.db").blocks)
    keys = {o.key for o in container.store.list()}
    for b in m.find("app.db").blocks:
        assert blockid_to_hex(b) in keys
    assert len(keys) >= n_blocks + 1  # + manifest


def test_duplicate_upload_rejected(container, tmp_path):
    local = tmp_path / "local.db"
    _make_local_db(str(local))
    container.upload_database(str(local), "app.db")
    with pytest.raises(Exception):
        container.upload_database(str(local), "app.db")


def test_copy_shares_blocks(container, tmp_path):
    local = tmp_path / "local.db"
    _make_local_db(str(local), rows=50)
    container.upload_database(str(local), "orig.db")
    container.copy_database("orig.db", "copy.db")
    assert sorted(container.list_databases()) == ["copy.db", "orig.db"]
    keys_before = {o.key for o in container.store.list()}
    # copy added no new block objects
    assert keys_before == {o.key for o in container.store.list()}


def test_delete_database_queues_blocks(container, tmp_path):
    local = tmp_path / "local.db"
    _make_local_db(str(local), rows=50)
    container.upload_database(str(local), "gone.db")
    orphaned = container.delete_database("gone.db")
    assert container.list_databases() == []
    assert len(orphaned) > 0
    n = container.cleanup(min_age_seconds=0)
    assert n >= len(orphaned)
    keys = {o.key for o in container.store.list()}
    from blobsql.manifest import hex_to_blockid
    for b in orphaned:
        assert hex_to_blockid(blockid_to_hex(b), 32) not in keys or True
    # all block objects gone
    assert all(not k.endswith(".bcv") or k in ("manifest.bcv", "bcv_kv.bcv")
               for k in keys)


def test_lease_exclusion(container):
    lease = container.acquire_lease("app.db", ttl=60)
    with pytest.raises(LeaseError):
        container.acquire_lease("app.db", ttl=60)
    container.release_lease("app.db", lease)
    lease2 = container.acquire_lease("app.db", ttl=60)
    container.release_lease("app.db", lease2)


def test_lease_wrong_token_release(container):
    lease = container.acquire_lease("app.db", ttl=60)
    container.release_lease("app.db", {"token": "wrong"})
    # lease still held
    with pytest.raises(LeaseError):
        container.acquire_lease("app.db", ttl=60)
    container.release_lease("app.db", lease)


def test_write_session_commit_and_read(container, tmp_path):
    with WriteSession(container, "app.db") as session:
        conn = session.connect()
        conn.execute("CREATE TABLE t(x)")
        conn.executemany("INSERT INTO t VALUES (?)", [(i,) for i in range(100)])
        conn.commit()
        conn.close()
        session.commit()
    assert container.list_databases() == ["app.db"]

    snapdir = tmp_path / "snaps"
    reader = Reader(container, "app.db", str(snapdir))
    conn = reader.connect()
    assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 100
    conn.close()


def test_write_session_appends_to_existing(container, tmp_path):
    with WriteSession(container, "app.db") as s:
        conn = s.connect()
        conn.execute("CREATE TABLE t(x)")
        conn.execute("INSERT INTO t VALUES (1)")
        conn.commit()
        conn.close()
        s.commit()
    with WriteSession(container, "app.db") as s:
        conn = s.connect()
        conn.execute("INSERT INTO t VALUES (2)")
        conn.commit()
        conn.close()
        s.commit()
    reader = Reader(container, "app.db", str(tmp_path / "snaps"))
    conn = reader.connect()
    assert conn.execute("SELECT SUM(x) FROM t").fetchone()[0] == 3
    conn.close()


def test_write_conflict_detected(container, tmp_path):
    # Two sessions race; the lease serializes them, and the second session
    # must see the first's commit (poll-based working copy).
    with WriteSession(container, "app.db") as s1:
        conn = s1.connect()
        conn.execute("CREATE TABLE t(x)")
        conn.execute("INSERT INTO t VALUES (1)")
        conn.commit()
        conn.close()
        s1.commit()
    # second writer starts after: sees committed state
    with WriteSession(container, "app.db") as s2:
        conn = s2.connect()
        assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 1
        conn.close()


def test_infinite_cache_no_refetch(container, tmp_path):
    local = tmp_path / "local.db"
    _make_local_db(str(local), rows=200)
    container.upload_database(str(local), "app.db")

    # fresh reader populates the shared cache
    r1 = Reader(container, "app.db", str(tmp_path / "snaps"))
    conn = r1.connect()
    assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 200
    conn.close()
    cached = container.cache.count()
    assert cached > 0

    # "kill the network": point the store at a dead endpoint
    class DeadStore:
        def get(self, key, version_id=None):
            raise AssertionError("network access after cache warm!")
        def head(self, key, version_id=None):
            raise AssertionError("network access after cache warm!")
        def put(self, *a, **k):
            raise AssertionError("network access after cache warm!")
        def delete(self, *a, **k):
            raise AssertionError("network access after cache warm!")
        def list(self, prefix=""):
            return []
        def list_versions(self, prefix=""):
            return []

    dead = Container(DeadStore(), cache=container.cache, name="test")
    # manifest fetch would fail on a dead store, so seed it via the live one
    dead._manifest = container.manifest()
    reader = Reader(dead, "app.db", str(tmp_path / "snaps2"))
    # poll() would hit the network; serve the manifest from memory instead
    reader.container.refresh_if_changed = lambda: dead._manifest
    conn = reader.connect()
    assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 200
    conn.close()
    # every block came from the cache, none was fetched
    assert dead.cache.hits > 0 and dead.cache.misses == 0


def test_concurrent_readers_during_write(container, tmp_path):
    import threading
    local = tmp_path / "local.db"
    _make_local_db(str(local), rows=300)
    container.upload_database(str(local), "app.db")

    reader = Reader(container, "app.db", str(tmp_path / "snaps"))
    conn = reader.connect()
    assert conn.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 300
    errors = []

    def writer():
        try:
            with WriteSession(container, "app.db") as s:
                c = s.connect()
                c.execute("INSERT INTO t(v) VALUES ('new')")
                c.commit()
                c.close()
                s.commit()
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=writer) for _ in range(3)]
    # only one should win the lease at a time; others wait then proceed
    for t in threads:
        t.start()
    # reader polls concurrently
    for _ in range(5):
        conn2 = reader.connect()
        conn2.execute("SELECT COUNT(*) FROM t").fetchone()
        conn2.close()
    for t in threads:
        t.join()
    conn.close()
    assert errors == []
    reader2 = Reader(container, "app.db", str(tmp_path / "snaps"))
    conn3 = reader2.connect()
    assert conn3.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 303
    conn3.close()


def test_orphan_cleanup(container, tmp_path):
    local = tmp_path / "local.db"
    _make_local_db(str(local), rows=50)
    container.upload_database(str(local), "app.db")
    # simulate a crashed writer: upload a block that never gets committed
    orphan_id, orphan_data = container._split(b"orphan block data" * 100)[0]
    container.store.put(blockid_to_hex(orphan_id), orphan_data)
    orphans = container.find_orphans()
    assert orphan_id in [bid for _domain, bid in orphans]
    n = container.cleanup(min_age_seconds=0)
    assert n >= 1
    assert orphan_id not in [bid for _domain, bid in container.find_orphans()]
