"""Tests for the serverless incremental Delta Lake export."""

import json
import os
import sqlite3
import threading

import pytest

from blobsql.cache import BlockCache
from blobsql.delta import DeltaExporter, DeltaImporter, read_delta_table
from blobsql.engine import Container
from blobsql.parquet import read_parquet
from blobsql.reader import Reader
from blobsql.writer import WriteSession
from conftest import ALL_BACKENDS, make_store


@pytest.fixture(params=ALL_BACKENDS)
def ctx(request, tmp_path, s3_server, az_server, gcs_server):
    store = make_store(request.param, tmp_path, s3_server, az_server, gcs_server)
    c = Container(store, cache=BlockCache(str(tmp_path / "cache")), name="test")
    c.create(blocksize=4096)
    return c, store, tmp_path


def _write(c, db, sql, delta=True):
    with WriteSession(c, db, delta=delta) as s:
        conn = s.connect()
        conn.executescript(sql)
        conn.commit()
        conn.close()
        return s.commit()


def _make_db(c, db="app.db"):
    _write(c, db, """
        CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT, score REAL);
        INSERT INTO users VALUES (1, 'alice', 9.5), (2, 'bob', NULL), (3, 'carol', 7.25);
        CREATE TABLE events(id INTEGER PRIMARY KEY, kind TEXT, payload BLOB);
        INSERT INTO events VALUES (1, 'click', x'0102'), (2, 'view', x'');
    """, delta=False)


def _read_delta_rows(store, prefix, part_path):
    data, _ = store.get(f"{prefix}/{part_path}")
    return read_parquet(data)


def _part_for_table(store, prefix, active, column_names):
    """Find the add-action part file whose parquet columns match the given
    table column names (disambiguates tables with equal row counts)."""
    for a in active:
        cols, _rows = _read_delta_rows(store, prefix, a["path"])
        if [c.name for c in cols] == list(column_names):
            return a["path"]
    raise AssertionError(f"no part file with columns {column_names}")


def test_export_creates_delta_table(ctx):
    c, store, tmp = ctx
    _make_db(c)
    exp = DeltaExporter(c, "delta/app.db", "app.db")
    r = exp.export(snapshot_dir=str(tmp / "snaps"))
    assert r["exported"] is True
    assert r["db_version"] == 1
    assert sorted(r["tables"]) == ["events", "users"]

    actions, active = read_delta_table(store, "delta/app.db")
    assert len(actions) == 3  # 1 metaData + 2 add
    meta = next(a for a in actions if "metaData" in a)["metaData"]
    assert meta["exportVersion"] == 1
    assert sorted(meta["exportTables"]) == ["events", "users"]
    schema_fields = {f["name"]: f["type"] for f in json.loads(meta["schemaString"])["fields"]}
    assert schema_fields["id"] == "integer"
    assert schema_fields["name"] == "string"
    assert schema_fields["score"] == "double"
    assert schema_fields["payload"] == "binary"
    assert len(active) == 2

    # part files are valid parquet with the right data
    cols, rows = _read_delta_rows(store, "delta/app.db",
                                  _part_for_table(store, "delta/app.db", active, ["id", "name", "score"]))
    assert {r[1] for r in rows} == {"alice", "bob", "carol"}
    cols, rows = _read_delta_rows(store, "delta/app.db",
                                  _part_for_table(store, "delta/app.db", active, ["id", "kind", "payload"]))
    assert {r[1] for r in rows} == {"click", "view"}


def test_export_is_idempotent(ctx):
    c, store, tmp = ctx
    _make_db(c)
    exp = DeltaExporter(c, "delta/app.db", "app.db")
    r1 = exp.export(snapshot_dir=str(tmp / "s"))
    r2 = exp.export(snapshot_dir=str(tmp / "s"))
    assert r1["exported"] is True
    assert r2["exported"] is False
    assert r2["reason"] == "up to date"
    # still exactly one log file
    logs = [o.key for o in store.list(prefix="delta/app.db/_delta_log/")]
    assert len(logs) == 1


def test_incremental_ticks(ctx):
    c, store, tmp = ctx
    _make_db(c)
    exp = DeltaExporter(c, "delta/app.db", "app.db")
    r1 = exp.tick(snapshot_dir=str(tmp / "s"))
    assert r1["exported"] and r1["db_version"] == 1

    # no new commits -> no-op tick
    r2 = exp.tick(snapshot_dir=str(tmp / "s"))
    assert r2["exported"] is False

    # new commit -> incremental export of the new version
    _write(c, "app.db", "INSERT INTO users VALUES (4, 'dave', 1.0);")
    r3 = exp.tick(snapshot_dir=str(tmp / "s"))
    assert r3["exported"] is True
    assert r3["db_version"] == 2

    # new log version appended, both versions present
    logs = sorted(o.key for o in store.list(prefix="delta/app.db/_delta_log/"))
    assert len(logs) == 2
    actions, active = read_delta_table(store, "delta/app.db")
    metas = [a["metaData"] for a in actions if "metaData" in a]
    assert [m["exportVersion"] for m in metas] == [1, 2]
    # both data generations live in the table (Delta append semantics)
    assert len(active) == 4


def test_export_pinned_to_timepoint(ctx):
    c, store, tmp = ctx
    _make_db(c)
    _write(c, "app.db", "INSERT INTO users VALUES (4, 'dave', 1.0);")
    _write(c, "app.db", "INSERT INTO users VALUES (5, 'erin', 2.0);")

    exp = DeltaExporter(c, "delta/app.db", "app.db")
    r = exp.export(at_version=2, snapshot_dir=str(tmp / "s"))
    assert r["exported"] is True
    assert r["db_version"] == 2
    actions, active = read_delta_table(store, "delta/app.db")
    meta = next(a for a in actions if "metaData" in a)["metaData"]
    assert meta["exportVersion"] == 2
    path = _part_for_table(store, "delta/app.db", active, ["id", "name", "score"])
    _cols, rows = _read_delta_rows(store, "delta/app.db", path)
    assert {r[1] for r in rows} == {"alice", "bob", "carol", "dave"}

    # a second pinned export at the same timepoint is independent (new log)
    r2 = exp.export(at_version=2, snapshot_dir=str(tmp / "s"))
    assert r2["exported"] is True
    logs = sorted(o.key for o in store.list(prefix="delta/app.db/_delta_log/"))
    assert len(logs) == 2


def test_concurrent_exporters_one_commit(ctx):
    c, store, tmp = ctx
    _make_db(c)
    results = []
    errors = []

    def run(i):
        try:
            exp = DeltaExporter(c, "delta/app.db", "app.db")
            results.append(exp.tick(snapshot_dir=str(tmp / f"s{i}")))
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=run, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    exported = [r for r in results if r["exported"]]
    assert len(exported) == 1  # exactly one daemon won the log commit
    logs = [o.key for o in store.list(prefix="delta/app.db/_delta_log/")]
    # winner's log + possible orphans from losers (harmless, unreferenced)
    assert len(logs) >= 1
    actions, active = read_delta_table(store, "delta/app.db")
    assert len(active) == 2


def test_export_tables_selection(ctx):
    c, store, tmp = ctx
    _make_db(c)
    exp = DeltaExporter(c, "delta/app.db", "app.db")
    r = exp.export(tables=["users"], snapshot_dir=str(tmp / "s"))
    assert r["exported"] is True
    assert list(r["tables"]) == ["users"]
    actions, active = read_delta_table(store, "delta/app.db")
    assert len(active) == 1


def test_export_unknown_db_raises(ctx):
    c, store, tmp = ctx
    exp = DeltaExporter(c, "delta/x", "nope.db")
    with pytest.raises(KeyError):
        exp.export(snapshot_dir=str(tmp / "s"))


def test_exported_parquet_matches_source(ctx):
    c, store, tmp = ctx
    _make_db(c)
    _write(c, "app.db", "INSERT INTO events VALUES (3, 'scroll', x'ffee');")
    exp = DeltaExporter(c, "delta/app.db", "app.db")
    exp.tick(snapshot_dir=str(tmp / "s"))
    actions, active = read_delta_table(store, "delta/app.db")
    path = _part_for_table(store, "delta/app.db", active, ["id", "kind", "payload"])
    cols, rows = _read_delta_rows(store, "delta/app.db", path)
    assert cols[2].spark_type == "binary"
    assert {r[2] for r in rows} == {b"\x01\x02", b"", b"\xff\xee"}


def test_daemon_ticks_pick_up_new_commits(ctx):
    """Simulate a periodic daemon: ticks follow the writer, one log
    commit per new database version, nothing else."""
    c, store, tmp = ctx
    _make_db(c)
    exp = DeltaExporter(c, "delta/app.db", "app.db")
    log_versions = []
    for i in range(3):
        r = exp.tick(snapshot_dir=str(tmp / "s"))
        assert r["exported"] is True
        log_versions.append(r["log_version"])
        _write(c, "app.db", f"INSERT INTO users VALUES ({10+i}, 'u{i}', {i}.0);")
    assert log_versions == [0, 1, 2]
    actions, active = read_delta_table(store, "delta/app.db")
    metas = [a["metaData"]["exportVersion"] for a in actions if "metaData" in a]
    assert metas == [1, 2, 3]
    # 3 generations x 2 tables appended
    assert len(active) == 6


# -- import (DeltaImporter) ------------------------------------------------------

def _read_table(c, db, table, tmp, snaps="rsnaps"):
    conn = Reader(c, db, str(tmp / snaps)).connect()
    try:
        rows = conn.execute(f'SELECT * FROM "{table}" ORDER BY 1').fetchall()
        decls = [(r[1], r[2]) for r in conn.execute(
            f'PRAGMA table_info("{table}")')]
    finally:
        conn.close()
    return rows, decls


def test_import_roundtrip_one_table(ctx):
    """Export one table, import it into a fresh database: rows and
    declared types round-trip (PK constraints are not preserved by the
    delta format)."""
    c, store, tmp = ctx
    _make_db(c)
    exp = DeltaExporter(c, "delta/app.db", "app.db")
    r = exp.export(tables=["users"], snapshot_dir=str(tmp / "s"))
    assert r["exported"] is True

    imp = DeltaImporter(c, "delta/app.db", "imported.db", "users")
    stats = imp.import_table()
    assert stats["imported"] is True
    assert stats["rows"] == 3
    assert stats["files"] == 1
    assert stats["log_version"] == 0

    rows, decls = _read_table(c, "imported.db", "users", tmp)
    assert rows == [(1, "alice", 9.5), (2, "bob", None), (3, "carol", 7.25)]
    assert decls == [("id", "INTEGER"), ("name", "TEXT"), ("score", "REAL")]


def test_import_uses_latest_generation(ctx):
    """blobsql exporter logs accumulate full-snapshot generations
    append-only; the importer must load only the NEWEST generation,
    not the union (which would duplicate rows)."""
    c, store, tmp = ctx
    _make_db(c)
    exp = DeltaExporter(c, "delta/app.db", "app.db")
    exp.export(tables=["users"], snapshot_dir=str(tmp / "s"))
    _write(c, "app.db", "INSERT INTO users VALUES (4, 'dave', 1.0);")
    exp.export(tables=["users"], snapshot_dir=str(tmp / "s"))

    stats = DeltaImporter(c, "delta/app.db", "imported.db", "users") \
        .import_table()
    assert stats["files"] == 1  # newest generation only
    rows, _decls = _read_table(c, "imported.db", "users", tmp)
    assert [r[1] for r in rows] == ["alice", "bob", "carol", "dave"]
    assert len(rows) == 4  # not 3 + 4 = 7


def test_import_existing_table_requires_append(ctx):
    c, store, tmp = ctx
    _make_db(c)
    DeltaExporter(c, "delta/app.db", "app.db") \
        .export(tables=["users"], snapshot_dir=str(tmp / "s"))
    imp = DeltaImporter(c, "delta/app.db", "imported.db", "users")
    imp.import_table()
    with pytest.raises(ValueError, match="already exists"):
        imp.import_table()
    stats = imp.import_table(append=True)
    assert stats["rows"] == 3
    rows, _decls = _read_table(c, "imported.db", "users", tmp)
    assert len(rows) == 6  # appended a second copy


def test_import_append_schema_mismatch(ctx):
    c, store, tmp = ctx
    _make_db(c)
    DeltaExporter(c, "delta/app.db", "app.db") \
        .export(tables=["users"], snapshot_dir=str(tmp / "s"))
    _write(c, "imported.db",
           "CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);")
    with pytest.raises(ValueError, match="do not match"):
        DeltaImporter(c, "delta/app.db", "imported.db", "users") \
            .import_table(append=True)


def test_import_refuses_multi_table_export(ctx):
    c, store, tmp = ctx
    _make_db(c)
    DeltaExporter(c, "delta/app.db", "app.db") \
        .export(snapshot_dir=str(tmp / "s"))  # both tables
    with pytest.raises(ValueError, match="multi-table"):
        DeltaImporter(c, "delta/app.db", "imported.db", "users") \
            .import_table()


def test_import_unknown_prefix(ctx):
    c, store, tmp = ctx
    with pytest.raises(KeyError, match="no delta log"):
        DeltaImporter(c, "delta/nope", "imported.db", "users").import_table()


# Real Spark-style Snappy parquet (pyarrow, dev-generated fixture):
# 3 rows x (id long, name string, score double, flag boolean, data binary)
SPARK_SNAPPY_B64 = "UEFSMRUAFTwVNiwVBhUAFQYVBhwYCAMAAAAAAAAAGAgBAAAAAAAAABYAKAgDAAAAAAAAABgIAQAAAAAAAAAREQAAAB4cAgAAAAYBAQAJAQEOLAAAAAADAAAAAAAAABUAFSwVMCwVBhUAFQYVBhw2AigDYm9iGAVhbGljZRERAAAAFlQCAAAAAwMFAAAAYWxpY2UDAAAAYm9iFQAVLBUwLBUGFQAVBhUGHBgIAAAAAAAAI0AYCAAAAAAAAB1AFgIoCAAAAAAAACNAGAgAAAAAAAAdQBERAAAAFlQCAAAAAwUAAAAAAAAjQAAAAAAAAB1AFQAVDhUSLBUGFQAVBhUGHBgBARgBABYCKAEBGAEAEREAAAAHGAIAAAADAwEVABUgFSQsFQYVABUGFQYcNgIoAgECGAAREQAAABA8AgAAAAMDAgAAAAECAAAAABUEGWw1ABgGc2NoZW1hFQoAFQQlAhgCaWQAFQwlAhgEbmFtZSUATBwAAAAVCiUCGAVzY29yZQAVACUCGARmbGFnABUMJQIYBGRhdGEAFgYZHBlcJgAcFQQZJQYAGRgCaWQVAhYGFroBFrQBJgg8GAgDAAAAAAAAABgIAQAAAAAAAAAWACgIAwAAAAAAAAAYCAEAAAAAAAAAEREAGRwVABUAFQIAPCkGGSYABgAAACYAHBUMGSUGABkYBG5hbWUVAhYGFnIWdia8ATw2AigDYm9iGAVhbGljZRERABkcFQAVABUCADwWEBkGGSYCBAAAACYAHBUKGSUGABkYBXNjb3JlFQIWBhaqARauASayAjwYCAAAAAAAACNAGAgAAAAAAAAdQBYCKAgAAAAAAAAjQBgIAAAAAAAAHUAREQAZHBUAFQAVAgA8KQYZJgIEAAAAJgAcFQAZJQYAGRgEZmxhZxUCFgYWVBZYJuADPBgBARgBABYCKAEBGAEAEREAGRwVABUAFQIAPCkGGSYCBAAAACYAHBUMGSUGABkYBGRhdGEVAhYGFloWXia4BDw2AigCAQIYABERABkcFQAVABUCADwWBBkGGSYCBAAAABaEBRYGJggWjgUAGRwYDEFSUk9XOnNjaGVtYRisAy8vLy8vemdCQUFBUUFBQUFBQUFLQUF3QUJnQUZBQWdBQ2dBQUFBQUJCQUFNQUFBQUNBQUlBQUFBQkFBSUFBQUFCQUFBQUFVQUFBRFFBQUFBa0FBQUFGd0FBQUF3QUFBQUJBQUFBRlQvLy84QUFBRUVFQUFBQUJnQUFBQUVBQUFBQUFBQUFBUUFBQUJrWVhSaEFBQUFBSUQvLy85OC8vLy9BQUFCQmhBQUFBQVlBQUFBQkFBQUFBQUFBQUFFQUFBQVpteGhad0FBQUFDby8vLy9wUC8vL3dBQUFRTVFBQUFBSEFBQUFBUUFBQUFBQUFBQUJRQUFBSE5qYjNKbEFBWUFDQUFHQUFZQUFBQUFBQUlBMVAvLy93QUFBUVVRQUFBQUhBQUFBQVFBQUFBQUFBQUFCQUFBQUc1aGJXVUFBQUFBQkFBRUFBUUFBQUFRQUJRQUNBQUdBQWNBREFBQUFCQUFFQUFBQUFBQUFRSVFBQUFBSEFBQUFBUUFBQUFBQUFBQUFnQUFBR2xrQUFBSUFBd0FDQUFIQUFnQUFBQUFBQUFCUUFBQUFBQUFBQUE9ABggcGFycXVldC1jcHAtYXJyb3cgdmVyc2lvbiAyNy4wLjAZXBwAABwAABwAABwAABwAAADKAwAAUEFSMQ=="


def test_import_standard_spark_layout_with_snappy(ctx):
    """A hand-built STANDARD delta directory (Spark-style metaData, no
    exportVersion) with a real pyarrow Snappy part file: standard
    active-set semantics (union of both versions' adds), snappy page
    decoding, and the SPARK_SQL type mapping."""
    import base64
    c, store, tmp = ctx
    data = base64.b64decode(SPARK_SNAPPY_B64)
    prefix = "spark/table1"
    store.put(f"{prefix}/part-0001.parquet", data)
    store.put(f"{prefix}/part-0002.parquet", data)
    schema = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "long", "nullable": True, "metadata": {}},
            {"name": "name", "type": "string", "nullable": True, "metadata": {}},
            {"name": "score", "type": "double", "nullable": True, "metadata": {}},
            {"name": "flag", "type": "boolean", "nullable": True, "metadata": {}},
            {"name": "data", "type": "binary", "nullable": True, "metadata": {}},
        ],
    }
    meta = {"metaData": {
        "id": "abc123", "format": {"provider": "parquet", "options": {}},
        "schemaString": json.dumps(schema), "partitionColumns": [],
        "configuration": {}, "createdTime": 1700000000000,
    }}
    add1 = {"add": {"path": "part-0001.parquet", "partitionValues": {},
                    "size": len(data), "modificationTime": 1700000000000,
                    "dataChange": True}}
    store.put(f"{prefix}/_delta_log/00000000000000000000.json",
              (json.dumps(meta) + "\n" + json.dumps(add1) + "\n").encode())
    add2 = {"add": {"path": "part-0002.parquet", "partitionValues": {},
                    "size": len(data), "modificationTime": 1700000001000,
                    "dataChange": True}}
    store.put(f"{prefix}/_delta_log/00000000000000000001.json",
              (json.dumps(add2) + "\n").encode())

    stats = DeltaImporter(c, prefix, "imported.db", "spark_table") \
        .import_table()
    assert stats["rows"] == 6  # 3 rows x 2 active files (standard union)
    assert stats["files"] == 2

    conn = Reader(c, "imported.db", str(tmp / "rsnaps")).connect()
    try:
        rows = conn.execute(
            "SELECT id, name, score, flag, data FROM spark_table").fetchall()
        decls = [(r[1], r[2]) for r in conn.execute(
            'PRAGMA table_info("spark_table")')]
    finally:
        conn.close()
    assert decls == [("id", "BIGINT"), ("name", "TEXT"), ("score", "REAL"),
                     ("flag", "BOOLEAN"), ("data", "BLOB")]
    assert sorted(rows) == sorted([
        (1, "alice", 9.5, 1, b"\x01\x02"),
        (2, "bob", None, 0, b""),
        (3, None, 7.25, None, None),
    ] * 2)
