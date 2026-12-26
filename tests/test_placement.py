"""Tests for multi-account containers: table->tablespace->account placement,
per-domain leases, concurrent disjoint writers, tunable consistency.

Two FileSystemBackends act as two storage accounts ("default" and "cold");
blocks of the assigned tablespace's tables must land only on "cold".
"""

import sqlite3
import threading

import pytest

from blobsql.backends import FileSystemBackend
from blobsql.cache import BlockCache
from blobsql.engine import Container, LeaseError, WriteConflict
from blobsql.manifest import blockid_to_hex, resolve_blocks
from blobsql.reader import Reader
from blobsql.writer import WriteSession


@pytest.fixture()
def multi(tmp_path):
    """A two-domain container (default + cold), 4 KiB blocks."""
    stores = {
        "default": FileSystemBackend(str(tmp_path / "default")),
        "cold": FileSystemBackend(str(tmp_path / "cold")),
    }
    c = Container(stores, cache=BlockCache(str(tmp_path / "cache")),
                  name="test")
    c.create(blocksize=4096)
    return c, stores, tmp_path


def _write(c, db, sql, delta=False, tables=None, consistency="eventual"):
    with WriteSession(c, db, delta=delta, tables=tables,
                      consistency=consistency) as s:
        conn = s.connect()
        conn.executescript(sql)
        conn.commit()
        conn.close()
        return s.commit()


def _count(c, db, tmp_path, at_version=None, tag="snap"):
    reader = Reader(c, db, str(tmp_path / tag))
    conn = reader.connect(at_db_version=at_version)
    try:
        return conn.execute("SELECT COUNT(*) FROM t1").fetchone()[0]
    finally:
        conn.close()


def _blocks_on(store, container, db="app.db"):
    """Set of block keys present on one domain's store."""
    manifest = container.manifest()
    tip = manifest.tip(db)
    blockids = resolve_blocks(manifest, tip)
    domains = tip.domains or ["default"] * len(blockids)
    on_store = {blockid_to_hex(b) for b, d in zip(blockids, domains)
                if d == ("cold" if store is container.stores["cold"]
                         else "default")}
    present = {o.key for o in store.list()}
    return on_store, present


def test_tablespace_assignment_and_routing(multi):
    c, _stores, tmp = multi
    _write(c, "app.db", "CREATE TABLE t1(x); CREATE TABLE t2(y);")
    result = c.create_tablespace("cold-ts", ["t2"], "cold")
    assert result["account"] == "cold"
    assert c.tablespace_of("t2") == "cold-ts"
    assert c.account_of_table("t2") == "cold"
    assert c.tablespace_of("t1") == "default"
    # duplicate assignment rejected
    with pytest.raises(Exception):
        c.create_tablespace("other", ["t2"], "cold")
    # unknown account rejected
    with pytest.raises(Exception):
        c.create_tablespace("bad", ["t1"], "no-such-account")


def test_blocks_routed_to_tablespace_account(multi):
    c, stores, tmp = multi
    _write(c, "app.db",
           "CREATE TABLE t1(x); INSERT INTO t1 SELECT zeroblob(9000) FROM "
           "(WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s "
           "WHERE n < 40) SELECT n FROM s);"
           "CREATE TABLE t2(y); INSERT INTO t2 SELECT zeroblob(9000) FROM "
           "(WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s "
           "WHERE n < 40) SELECT n FROM s);")
    c.create_tablespace("cold-ts", ["t2"], "cold")
    _write(c, "app.db", "INSERT INTO t1 VALUES ('a'); INSERT INTO t2 "
                        "VALUES ('b');", delta=True, tables=["t1", "t2"])

    manifest = c.manifest()
    tip = manifest.tip("app.db")
    blockids = resolve_blocks(manifest, tip)
    domains = tip.domains
    assert len(domains) == len(blockids)
    assert "cold" in domains and "default" in domains

    # every block listed as cold must exist on the cold store, every default
    # block on the default store. (The reverse direction cannot be asserted:
    # blocks are content-addressed and deduplicated, so a block shared between
    # t1 and t2 lives on exactly one domain even though both reference it.)
    cold_prefixes = {o.key[:32] for o in stores["cold"].list()}
    default_prefixes = {o.key[:32] for o in stores["default"].list()}
    for bid, domain in zip(blockids, domains):
        key = blockid_to_hex(bid)
        if domain == "cold":
            assert key[:32] in cold_prefixes, key
        else:
            assert key[:32] in default_prefixes, key


def test_concurrent_writers_disjoint_tablespaces(multi):
    """Two writers touching disjoint tables commit concurrently (delta mode)."""
    c, _stores, tmp = multi
    _write(c, "app.db",
           "CREATE TABLE t1(x); CREATE TABLE t2(y); "
           "INSERT INTO t1 VALUES (0); INSERT INTO t2 VALUES (0);")
    c.create_tablespace("cold-ts", ["t2"], "cold")

    errors = []
    versions = {}

    def writer(table, n):
        try:
            v = _write(c, "app.db", f"INSERT INTO {table} VALUES ({n});",
                       delta=True, tables=[table])
            versions[table] = v
        except Exception as e:
            errors.append(e)

    t1 = threading.Thread(target=writer, args=("t1", 1))
    t2 = threading.Thread(target=writer, args=("t2", 2))
    t1.start(); t2.start(); t1.join(); t2.join()
    assert errors == [], errors
    # both writes landed: 2 rows each (0 + 1)
    reader = Reader(c, "app.db", str(tmp / "snap"))
    conn = reader.connect()
    try:
        assert conn.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM t2").fetchone()[0] == 2
    finally:
        conn.close()


def test_same_domain_writers_serialize(multi):
    """Two writers touching the SAME tablespace serialize on the lease."""
    c, _stores, tmp = multi
    _write(c, "app.db", "CREATE TABLE t1(x); INSERT INTO t1 VALUES (0);")
    c.create_tablespace("cold-ts", ["t1"], "cold")

    errors = []
    order = []

    def writer(n):
        try:
            _write(c, "app.db", f"INSERT INTO t1 VALUES ({n});",
                   delta=True, tables=["t1"], )
            order.append(n)
        except Exception as e:
            errors.append(e)

    t1 = threading.Thread(target=writer, args=(1,))
    t2 = threading.Thread(target=writer, args=(2,))
    t1.start(); t2.start(); t1.join(); t2.join()
    # both eventually succeed (lease_wait retries), no lost updates
    assert errors == [], errors
    reader = Reader(c, "app.db", str(tmp / "snap"))
    conn = reader.connect()
    try:
        assert conn.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 3
    finally:
        conn.close()


def test_domain_crossing_write_rejected(multi):
    """A write whose blocks land in a tablespace the session did not lease
    is rejected (no silent cross-account corruption).

    The write must be large enough that t2's blocks are not merely shared
    pages inside t1-owned blocks: with 4 KiB blocks each table owns its own
    blocks, so writing t2 changes only cold-domain blocks.
    """
    c, _stores, tmp = multi
    _write(c, "app.db",
           "CREATE TABLE t1(x); INSERT INTO t1 SELECT zeroblob(9000) FROM "
           "(WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s "
           "WHERE n < 40) SELECT n FROM s);"
           "CREATE TABLE t2(y); INSERT INTO t2 SELECT zeroblob(9000) FROM "
           "(WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s "
           "WHERE n < 40) SELECT n FROM s);")
    c.create_tablespace("cold-ts", ["t2"], "cold")
    # write touches t2's tablespace but only leases t1's domain
    with pytest.raises(WriteConflict):
        _write(c, "app.db", "INSERT INTO t2 VALUES (1);", delta=True,
               tables=["t1"])


def test_strong_consistency_read_your_writes(multi):
    c, _stores, tmp = multi
    _write(c, "app.db", "CREATE TABLE t1(x); INSERT INTO t1 VALUES (1);")
    # strong: after commit returns, a fresh poll must see the write
    v = _write(c, "app.db", "INSERT INTO t1 VALUES (2);", delta=True,
               consistency="strong")
    assert v == 2
    fresh = c.poll()
    assert fresh.tip("app.db").version == 2
    reader = Reader(c, "app.db", str(tmp / "snap"))
    conn = reader.connect()
    try:
        assert conn.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 2
    finally:
        conn.close()


def test_timepoint_read_with_routing(multi):
    """Historical reads route by the placement recorded at that version."""
    c, stores, tmp = multi
    _write(c, "app.db", "CREATE TABLE t1(x); CREATE TABLE t2(y);")
    c.create_tablespace("cold-ts", ["t2"], "cold")
    _write(c, "app.db", "INSERT INTO t1 VALUES (1); INSERT INTO t2 VALUES "
                        "(1);", delta=True, tables=["t1", "t2"])
    _write(c, "app.db", "INSERT INTO t1 VALUES (2); INSERT INTO t2 VALUES "
                        "(2);", delta=True, tables=["t1", "t2"])
    # timepoint read at version 2 (after tablespace assignment, before the
    # second write)
    reader = Reader(c, "app.db", str(tmp / "snap"))
    conn = reader.connect(at_db_version=2)
    try:
        assert conn.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM t2").fetchone()[0] == 1
    finally:
        conn.close()
    # current read sees both writes
    reader2 = Reader(c, "app.db", str(tmp / "snap2"))
    conn = reader2.connect()
    try:
        assert conn.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM t2").fetchone()[0] == 2
    finally:
        conn.close()


def test_compaction_preserves_placement(multi):
    c, stores, tmp = multi
    _write(c, "app.db", "CREATE TABLE t1(x); CREATE TABLE t2(y);")
    c.create_tablespace("cold-ts", ["t2"], "cold")
    for i in range(3):
        _write(c, "app.db",
               f"INSERT INTO t1 VALUES ({i}); INSERT INTO t2 VALUES ({i});",
               delta=True, tables=["t1", "t2"])
    result = c.compact_database("app.db", at_version=2)
    assert result["compacted"] is True
    # new base carries per-block domains
    manifest = c.manifest()
    base = [e for e in manifest.entries("app.db")
            if e.version == 2 and e.parentid == 0]
    assert base and base[0].domains
    assert "cold" in base[0].domains
    # cold blocks still only on the cold store
    cold_present = {o.key for o in stores["cold"].list()}
    cold_prefixes = {k[:32] for k in cold_present}
    for bid, domain in zip(resolve_blocks(manifest, base[0]),
                           base[0].domains):
        if domain == "cold":
            assert blockid_to_hex(bid)[:32] in cold_prefixes
    # timepoint read still works (version 2 = base + first delta write)
    reader = Reader(c, "app.db", str(tmp / "snap"))
    conn = reader.connect(at_db_version=2)
    try:
        assert conn.execute("SELECT COUNT(*) FROM t2").fetchone()[0] == 1
    finally:
        conn.close()


def test_mixed_backend_types_same_container(tmp_path):
    """default on fs, cold on a (dev) S3 - different backend types in one
    container."""
    from blobsql.backends import S3Backend, S3Config
    from blobsql.devserver import DevS3Server
    with DevS3Server(str(tmp_path / "s3root"), bucket="cold") as server:
        stores = {
            "default": FileSystemBackend(str(tmp_path / "default")),
            "cold": S3Backend(S3Config(endpoint=server.endpoint, bucket="cold",
                                       access_key="t", secret_key="t")),
        }
        c = Container(stores, cache=BlockCache(str(tmp_path / "cache")),
                      name="test")
        c.create(blocksize=4096)
        _write(c, "app.db", "CREATE TABLE t1(x); CREATE TABLE t2(y);")
        c.create_tablespace("cold-ts", ["t2"], "cold")
        _write(c, "app.db", "INSERT INTO t1 VALUES (1); INSERT INTO t2 VALUES "
                            "(1);", delta=True, tables=["t1", "t2"])
        reader = Reader(c, "app.db", str(tmp_path / "snap"))
        conn = reader.connect()
        try:
            assert conn.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 1
            assert conn.execute("SELECT COUNT(*) FROM t2").fetchone()[0] == 1
        finally:
            conn.close()
        # t2's blocks are on the S3 dev server, t1's on the fs store
        manifest = c.manifest()
        tip = manifest.tip("app.db")
        blockids = resolve_blocks(manifest, tip)
        s3_keys = {o.key for o in stores["cold"].list()}
        fs_keys = {o.key for o in stores["default"].list()}
        s3_prefixes = {k[:32] for k in s3_keys}
        fs_prefixes = {k[:32] for k in fs_keys}
        for bid, domain in zip(blockids, tip.domains):
            key = blockid_to_hex(bid)
            if domain == "cold":
                assert key[:32] in s3_prefixes
            else:
                assert key[:32] in fs_prefixes


def test_upload_routes_blocks(multi):
    """upload_database routes blocks per tablespace assignment."""
    c, stores, tmp = multi
    # create tablespace assignment FIRST (routing is read at upload time)
    _write(c, "app.db", "CREATE TABLE t1(x); CREATE TABLE t2(y);")
    c.create_tablespace("cold-ts", ["t2"], "cold")
    local = tmp / "local.db"
    conn = sqlite3.connect(local)
    conn.executescript(
        "CREATE TABLE t1(x); CREATE TABLE t2(y);"
        "INSERT INTO t1 SELECT zeroblob(9000) FROM (WITH RECURSIVE s(n) AS "
        "(SELECT 1 UNION ALL SELECT n+1 FROM s WHERE n < 40) SELECT n FROM s);"
        "INSERT INTO t2 SELECT zeroblob(9000) FROM (WITH RECURSIVE s(n) AS "
        "(SELECT 1 UNION ALL SELECT n+1 FROM s WHERE n < 40) SELECT n FROM s);")
    conn.commit(); conn.close()
    # delete and re-upload to exercise routing on a fresh db
    c.delete_database("app.db")
    c.upload_database(str(local), "app.db")
    manifest = c.manifest()
    tip = manifest.tip("app.db")
    blockids = resolve_blocks(manifest, tip)
    domains = tip.domains
    assert domains and "cold" in domains
    cold_present = {o.key for o in stores["cold"].list()}
    cold_prefixes = {k[:32] for k in cold_present}
    for bid, domain in zip(blockids, domains):
        if domain == "cold":
            assert blockid_to_hex(bid)[:32] in cold_prefixes
    reader = Reader(c, "app.db", str(tmp / "snap"))
    conn = reader.connect()
    try:
        assert conn.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 40
        assert conn.execute("SELECT COUNT(*) FROM t2").fetchone()[0] == 40
    finally:
        conn.close()


def test_cleanup_scans_all_domains(multi):
    c, stores, tmp = multi
    _write(c, "app.db", "CREATE TABLE t1(x); CREATE TABLE t2(y);")
    c.create_tablespace("cold-ts", ["t2"], "cold")
    _write(c, "app.db", "INSERT INTO t2 VALUES (1);", delta=True, tables=["t2"])
    # orphan block on the cold domain
    orphan_id, orphan_data = c._split(b"orphan on cold" * 100)[0]
    stores["cold"].put(blockid_to_hex(orphan_id), orphan_data)
    orphans = c.find_orphans()
    assert (orphan_id) in [bid for _d, bid in orphans]
    n = c.cleanup(min_age_seconds=0)
    assert n >= 1
    assert orphan_id not in [bid for _d, bid in c.find_orphans()]
    # cold store still holds the real t2 blocks
    assert len(stores["cold"].list()) > 0


def test_domains_survive_manifest_reload(multi):
    """Placement recorded on manifest entries survives a serialize/parse
    round trip: a FRESH container handle (fresh manifest fetch, no in-memory
    state) must route every block to the domain it actually lives on."""
    c, stores, tmp = multi
    _write(c, "app.db",
           "CREATE TABLE t1(x); INSERT INTO t1 SELECT zeroblob(9000) FROM "
           "(WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s "
           "WHERE n < 40) SELECT n FROM s);"
           "CREATE TABLE t2(y); INSERT INTO t2 SELECT zeroblob(9000) FROM "
           "(WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s "
           "WHERE n < 40) SELECT n FROM s);")
    c.create_tablespace("cold-ts", ["t2"], "cold")
    _write(c, "app.db", "INSERT INTO t1 VALUES ('a'); INSERT INTO t2 "
                        "VALUES ('b');", delta=True, tables=["t1", "t2"])
    # compact so the tip is a fresh base carrying per-block domains
    c.compact_database("app.db")

    # fresh handle: no cached manifest, no cache dir state
    fresh = Container(stores, cache=BlockCache(str(tmp / "cache2")),
                      name="test")
    manifest = fresh.poll()
    tip = manifest.tip("app.db")
    assert tip.domains, "domains lost across manifest reload"
    blockids = resolve_blocks(manifest, tip)
    assert len(tip.domains) == len(blockids)
    cold_keys = {o.key for o in stores["cold"].list()}
    default_keys = {o.key for o in stores["default"].list()}
    for bid, domain in zip(blockids, tip.domains):
        key = blockid_to_hex(bid)
        if domain == "cold":
            assert key in cold_keys, f"{key} recorded cold but not on cold"
        else:
            assert key in default_keys, f"{key} recorded default but not on default"
    # a fresh reader must materialize the database from the routed blocks
    reader = Reader(fresh, "app.db", str(tmp / "snap-fresh"))
    conn = reader.connect()
    try:
        # 40 initial rows + 1 inserted row per table
        assert conn.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 41
        assert conn.execute("SELECT COUNT(*) FROM t2").fetchone()[0] == 41
    finally:
        conn.close()
