"""MongoDB wire frontend, phase 4 (indexes + admin commands) - wire and
unit tests.

Covers count, distinct, createIndexes/listIndexes/dropIndexes (SQLite
expression indexes on json_extract paths), findAndModify, drop and
dropDatabase through the raw-socket MongoClient helper, plus the
key_from_path / _parse_index_sql units. Real-pymongo integration runs
dev-only in WSL.
"""

import pytest

from blobsql.serve.mongowire import _parse_index_sql
from blobsql.serve.mql import MqlError, _json_path, key_from_path

from test_mongodb import MongoClient, mongo_served  # noqa: F401 (fixture)
from test_mongodb_crud import _find, _insert


# -- unit: path inversion and index SQL parsing ------------------------------------

def test_key_from_path_roundtrip():
    for key in ("a", "a.b", "a.0", "a.b.0.c", "weird name", "x.y z"):
        assert key_from_path(_json_path(key)) == key
    assert key_from_path("$") == ""
    with pytest.raises(MqlError):
        key_from_path("not-a-path")


def test_parse_index_sql_ours():
    sql = ('CREATE INDEX "a_1" ON "coll" '
           "(json_extract(doc, '$.a') ASC)")
    spec = _parse_index_sql("a_1", sql)
    assert spec == {"v": 2, "key": {"a": 1}, "name": "a_1"}
    sql = ('CREATE UNIQUE INDEX IF NOT EXISTS "u" ON "coll" '
           "(json_extract(doc, '$.a') DESC, "
           "json_extract(doc, '$.\"b c\"') ASC)")
    spec = _parse_index_sql("u", sql)
    assert spec == {"v": 2, "key": {"a": -1, "b c": 1}, "name": "u",
                    "unique": True}


def test_parse_index_sql_foreign_skipped():
    assert _parse_index_sql("x", "CREATE INDEX x ON t (a, b)") is None
    assert _parse_index_sql("x", None) is None
    assert _parse_index_sql("x", "CREATE INDEX \"y\" ON \"t\" (a)") is None


# -- wire: count / distinct -----------------------------------------------------------

def test_count(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        # missing collection counts as zero
        r = client.command({"count": "nope", "$db": "testdb"})
        assert r == {"ok": 1.0, "n": 0}
        _insert(client, "c", [{"a": 1}, {"a": 2}, {"a": 2}, {"b": 1}])
        r = client.command({"count": "c", "$db": "testdb"})
        assert r["n"] == 4
        r = client.command({"count": "c", "$db": "testdb",
                            "query": {"a": 2}})
        assert r["n"] == 2
        r = client.command({"count": "c", "$db": "testdb",
                            "query": {"a": {"$gte": 1}}, "skip": 1,
                            "limit": 2})
        assert r["n"] == 2
    finally:
        client.close()


def test_distinct(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        r = client.command({"distinct": "nope", "key": "a", "$db": "testdb"})
        assert r == {"ok": 1.0, "values": []}
        _insert(client, "d", [{"a": 1, "tags": ["x", "y"]},
                              {"a": 2, "tags": ["y", "z"]},
                              {"a": 1}, {"b": 1}])
        r = client.command({"distinct": "d", "key": "a", "$db": "testdb"})
        assert sorted(r["values"]) == [1, 2]
        # array fields contribute their elements
        r = client.command({"distinct": "d", "key": "tags", "$db": "testdb"})
        assert sorted(r["values"]) == ["x", "y", "z"]
        # query filter pushes down
        r = client.command({"distinct": "d", "key": "a", "$db": "testdb",
                            "query": {"a": {"$gt": 1}}})
        assert r["values"] == [2]
        # missing key refused
        r = client.command({"distinct": "d", "$db": "testdb"})
        assert r["ok"] == 0.0 and r["code"] == 2
    finally:
        client.close()


# -- wire: indexes ----------------------------------------------------------------------

def _list_indexes(client, coll, db="testdb"):
    r = client.command({"listIndexes": coll, "$db": db})
    assert r["ok"] == 1.0, r
    return r["cursor"]["firstBatch"]


def test_create_and_list_indexes(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "idx", [{"a": 1, "b": 2}, {"a": 2, "b": 1}])
        # listIndexes on a fresh collection shows only _id_
        specs = _list_indexes(client, "idx")
        assert specs == [{"v": 2, "key": {"_id": 1}, "name": "_id_"}]
        r = client.command({"createIndexes": "idx", "$db": "testdb",
                            "indexes": [
                                {"key": {"a": 1}, "name": "a_1"},
                                {"key": {"a": -1, "b": 1}, "name": "ab",
                                 "unique": True}]})
        assert r["ok"] == 1.0
        assert r["numIndexesBefore"] == 1
        assert r["numIndexesAfter"] == 3
        specs = _list_indexes(client, "idx")
        by_name = {s["name"]: s for s in specs}
        assert by_name["a_1"]["key"] == {"a": 1}
        assert by_name["ab"]["key"] == {"a": -1, "b": 1}
        assert by_name["ab"]["unique"] is True
        # same-name re-create is a no-op
        r = client.command({"createIndexes": "idx", "$db": "testdb",
                            "indexes": [{"key": {"a": 1}, "name": "a_1"}]})
        assert r["numIndexesBefore"] == 3
        assert r["numIndexesAfter"] == 3
        # _id-only spec is served by the PRIMARY KEY: nothing to create
        r = client.command({"createIndexes": "idx", "$db": "testdb",
                            "indexes": [{"key": {"_id": 1}}]})
        assert r["ok"] == 1.0 and r["numIndexesAfter"] == 3
        # unsupported options refused
        r = client.command({"createIndexes": "idx", "$db": "testdb",
                            "indexes": [{"key": {"a": 1}, "name": "s",
                                         "sparse": True}]})
        assert r["ok"] == 0.0 and r["code"] == 2
        # listIndexes on a missing collection is NamespaceNotFound
        r = client.command({"listIndexes": "nope", "$db": "testdb"})
        assert r["ok"] == 0.0 and r["code"] == 26
    finally:
        client.close()


def test_unique_index_enforced(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "u", [{"a": 1}])
        r = client.command({"createIndexes": "u", "$db": "testdb",
                            "indexes": [{"key": {"a": 1}, "name": "a_1",
                                         "unique": True}]})
        assert r["ok"] == 1.0, r
        r = _insert(client, "u", [{"a": 1}])
        assert r["ok"] == 0.0 and r["code"] == 11000
        # docs without the field (NULL) do not collide
        r = _insert(client, "u", [{"b": 1}, {"b": 2}])
        assert r == {"ok": 1.0, "n": 2}
    finally:
        client.close()


def test_drop_indexes(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "di", [{"a": 1}])
        client.command({"createIndexes": "di", "$db": "testdb", "indexes": [
            {"key": {"a": 1}, "name": "a_1"},
            {"key": {"b": 1}, "name": "b_1"}]})
        assert len(_list_indexes(client, "di")) == 3
        # unknown index -> IndexNotFound (27)
        r = client.command({"dropIndexes": "di", "index": "nope",
                            "$db": "testdb"})
        assert r["ok"] == 0.0 and r["code"] == 27
        # the _id index cannot be dropped
        r = client.command({"dropIndexes": "di", "index": "_id_",
                            "$db": "testdb"})
        assert r["ok"] == 0.0 and r["code"] == 2
        # drop one by name
        r = client.command({"dropIndexes": "di", "index": "a_1",
                            "$db": "testdb"})
        assert r["ok"] == 1.0
        assert [s["name"] for s in _list_indexes(client, "di")] == \
            ["_id_", "b_1"]
        # "*" drops the rest (never _id_)
        r = client.command({"dropIndexes": "di", "index": "*",
                            "$db": "testdb"})
        assert r["ok"] == 1.0
        assert [s["name"] for s in _list_indexes(client, "di")] == ["_id_"]
        # missing collection -> NamespaceNotFound
        r = client.command({"dropIndexes": "nope", "index": "*",
                            "$db": "testdb"})
        assert r["ok"] == 0.0 and r["code"] == 26
    finally:
        client.close()


# -- wire: findAndModify ------------------------------------------------------------------

def test_findandmodify_update(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "fm", [{"n": 1, "s": "a"}, {"n": 2, "s": "b"},
                               {"n": 3, "s": "c"}])
        # default: returns the OLD document; sort picks the target
        r = client.command({"findAndModify": "fm", "$db": "testdb",
                            "query": {"n": {"$gte": 2}},
                            "sort": {"n": -1},
                            "update": {"$set": {"s": "z"}}})
        assert r["ok"] == 1.0
        assert r["value"]["n"] == 3 and r["value"]["s"] == "c"
        assert r["lastErrorObject"] == {"n": 1, "updatedExisting": True}
        # new: true returns the updated document
        r = client.command({"findAndModify": "fm", "$db": "testdb",
                            "query": {"n": 3}, "new": True,
                            "update": {"$inc": {"n": 10}}})
        assert r["value"]["n"] == 13
        # no match and no upsert: value null, nothing created
        r = client.command({"findAndModify": "fm", "$db": "testdb",
                            "query": {"n": 99},
                            "update": {"$set": {"x": 1}}})
        assert r["value"] is None
        assert r["lastErrorObject"] == {"n": 0, "updatedExisting": False}
        # projection via "fields"
        r = client.command({"findAndModify": "fm", "$db": "testdb",
                            "query": {"n": 1}, "new": True,
                            "update": {"$set": {"s": "q"}},
                            "fields": {"s": 1, "_id": 0}})
        assert r["value"] == {"s": "q"}
    finally:
        client.close()


def test_findandmodify_remove_and_upsert(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "fr", [{"n": 1}, {"n": 2}])
        r = client.command({"findAndModify": "fr", "$db": "testdb",
                            "query": {"n": 1}, "remove": True})
        assert r["value"]["n"] == 1
        assert len(_find(client, "fr")["cursor"]["firstBatch"]) == 1
        # remove + update refused
        r = client.command({"findAndModify": "fr", "$db": "testdb",
                            "query": {}, "remove": True,
                            "update": {"$set": {"x": 1}}})
        assert r["ok"] == 0.0 and r["code"] == 2
        # upsert into a missing collection creates it
        r = client.command({"findAndModify": "newcoll", "$db": "testdb",
                            "query": {"k": "v"}, "upsert": True, "new": True,
                            "update": {"$set": {"n": 1}}})
        assert r["ok"] == 1.0
        assert r["value"]["k"] == "v" and r["value"]["n"] == 1
        assert r["lastErrorObject"]["updatedExisting"] is False
        assert "upserted" in r["lastErrorObject"]
        # upsert without new: true returns null value
        r = client.command({"findAndModify": "newcoll", "$db": "testdb",
                            "query": {"k": "w"}, "upsert": True,
                            "update": {"$set": {"n": 2}}})
        assert r["value"] is None
        assert "upserted" in r["lastErrorObject"]
        # missing collection, no upsert: value null, collection not created
        r = client.command({"findAndModify": "never", "$db": "testdb",
                            "query": {}, "update": {"$set": {"x": 1}}})
        assert r["value"] is None
        r = client.command({"listCollections": 1, "$db": "testdb"})
        names = [c["name"] for c in r["cursor"]["firstBatch"]]
        assert "never" not in names
    finally:
        client.close()


# -- wire: drop / dropDatabase --------------------------------------------------------------

def test_drop_collection(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "gone", [{"a": 1}])
        r = client.command({"drop": "gone", "$db": "testdb"})
        assert r == {"ok": 1.0}
        assert _find(client, "gone")["cursor"]["firstBatch"] == []
        # dropping again is NamespaceNotFound
        r = client.command({"drop": "gone", "$db": "testdb"})
        assert r["ok"] == 0.0 and r["code"] == 26
    finally:
        client.close()


def test_drop_database(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "t", [{"a": 1}])
        r = client.command({"dropDatabase": 1, "$db": "testdb"})
        assert r == {"ok": 1.0, "dropped": "testdb"}
        # the database is gone: further commands answer NamespaceNotFound
        r = client.command({"find": "t", "$db": "testdb"})
        assert r["ok"] == 0.0 and r["code"] == 26
        r = client.command({"dropDatabase": 1, "$db": "testdb"})
        assert r["ok"] == 0.0 and r["code"] == 26
        # other databases are untouched
        r = client.command({"listDatabases": 1, "$db": "admin"})
        assert "testdb" not in [d["name"] for d in r["databases"]]
    finally:
        client.close()
