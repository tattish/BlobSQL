"""MongoDB wire frontend, phase 1 (CRUD) - wire and translation tests.

Covers the MQL -> SQL translator and Extended JSON storage codec
(serve/mql.py) as units, and insert/find/update/delete, cursors
(getMore/killCursors) and the list commands through the raw-socket
MongoClient helper. Real-pymongo integration (the phase-1 exit
criteria) runs dev-only in WSL.
"""

import datetime as dt
import uuid

import pytest

from blobsql.serve.bson import ObjectId, Regex
from blobsql.serve.mql import (MqlError, apply_projection, dumps_document,
                               id_column_value, loads_document,
                               replacement_document, translate_filter,
                               translate_sort, translate_update)

from test_mongodb import MongoClient, mongo_served  # noqa: F401 (fixture)


# -- unit: Extended JSON storage codec -------------------------------------------

def test_extjson_roundtrip_types():
    oid = ObjectId.generate()
    when = dt.datetime(2024, 5, 6, 7, 8, 9, 123000, tzinfo=dt.timezone.utc)
    doc = {"oid": oid, "when": when, "blob": b"\x01\x02",
           "uuid": uuid.UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
           "re": Regex("^x", "i"), "n": 5, "f": 1.5, "s": "t",
           "b": True, "z": None, "arr": [1, {"k": oid}],
           "sub": {"d": when}}
    assert loads_document(dumps_document(doc)) == doc


def test_extjson_plain_json_untouched():
    # numbers/strings/bools/null stay native JSON (json_extract-able)
    text = dumps_document({"a": 1, "b": "x", "c": True, "d": None})
    assert text == '{"a":1,"b":"x","c":true,"d":null}'


def test_id_column_value_encoding():
    oid = ObjectId.generate()
    assert id_column_value(oid) == oid.raw
    assert id_column_value(5) == b"5"
    assert id_column_value("a") == b'"a"'
    with pytest.raises(MqlError):
        id_column_value(None)


# -- unit: filter / sort / projection / update translation --------------------------

def test_json_path_translation():
    where, params = translate_filter({"a.b": 1})
    assert "$.a.b" in where and params == [1]
    where, _ = translate_filter({"a.0": 1})
    assert "$.a[0]" in where
    where, _ = translate_filter({"weird name": 1})
    assert '$."weird name"' in where


def test_translate_filter_operators():
    where, params = translate_filter({"a": {"$gt": 5, "$lt": 10}})
    assert ">" in where and "<" in where and params == [5, 10]
    where, params = translate_filter({"a": {"$in": [1, 2]}})
    assert "OR" in where and params == [1, 2]
    where, _ = translate_filter({"a": {"$exists": False}})
    assert "json_type" in where and "IS NULL" in where
    where, params = translate_filter({"a": None})
    assert "IS NULL" in where and params == []
    where, params = translate_filter({"$or": [{"a": 1}, {"b": 2}]})
    assert "OR" in where and params == [1, 2]
    where, params = translate_filter({"a": {"$ne": 5}})
    assert "IS NULL OR" in where and params == [5]


def test_translate_filter_id_column():
    oid = ObjectId.generate()
    where, params = translate_filter({"_id": oid})
    assert where == "_id = ?" and params == [oid.raw]
    where, params = translate_filter({"_id": {"$in": [oid, 5]}})
    assert params == [oid.raw, b"5"]


def test_translate_filter_unsupported_shapes():
    for bad in ({"a": {"$regex": "^x"}}, {"a": {"b": 1}}, {"a": [1, 2]},
                {"$where": "x"}, {"a": {"$elemMatch": {"b": 1}}}):
        with pytest.raises(MqlError):
            translate_filter(bad)


def test_translate_sort():
    assert translate_sort({"a": 1, "_id": -1}) == \
        "json_extract(doc, '$.a') ASC, _id DESC"
    with pytest.raises(MqlError):
        translate_sort({"a": "text"})


def test_apply_projection():
    doc = {"_id": 1, "a": 2, "b": 3}
    assert apply_projection(doc, None) == doc
    assert apply_projection(doc, {"a": 1}) == {"_id": 1, "a": 2}
    assert apply_projection(doc, {"a": 1, "_id": 0}) == {"a": 2}
    assert apply_projection(doc, {"a": 0}) == {"_id": 1, "b": 3}
    with pytest.raises(MqlError):
        apply_projection(doc, {"a": 1, "b": 0})
    with pytest.raises(MqlError):
        apply_projection(doc, {"a.b": 1})


def test_translate_update():
    expr, params = translate_update({"$set": {"a": 1, "b.c": "x"}})
    assert expr.startswith("json_set(json_set(doc") and len(params) == 2
    expr, params = translate_update({"$unset": {"a": "", "b": ""}})
    assert expr.startswith("json_remove(doc") and params == []
    expr, _ = translate_update({"$set": {"a": 1}, "$unset": {"b": ""}})
    assert "json_remove(json_set(doc" in expr
    assert translate_update({"a": 1}) is None  # replacement style
    assert replacement_document({"_id": 9, "a": 1}) == '{"a":1}'
    for bad in ({"$inc": {"a": 1}}, {"$set": {"_id": 1}},
                {"$push": {"a": 1}}):
        with pytest.raises(MqlError):
            translate_update(bad)


# -- wire helpers --------------------------------------------------------------------

def _insert(client, coll, docs, db="testdb"):
    return client.command({"insert": coll, "$db": db},
                          sequences={"documents": docs})


def _find(client, coll, flt=None, db="testdb", **kw):
    cmd = {"find": coll, "$db": db, "filter": flt or {}}
    cmd.update(kw)
    return client.command(cmd)


# -- wire: phase 1 CRUD ----------------------------------------------------------------

def test_insert_find_roundtrip(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        r = _insert(client, "people", [{"name": "alice", "age": 30},
                                       {"name": "bob", "age": 25}])
        assert r == {"ok": 1.0, "n": 2}
        r = _find(client, "people")
        batch = r["cursor"]["firstBatch"]
        assert len(batch) == 2
        assert all(isinstance(d["_id"], ObjectId) for d in batch)
        assert sorted(d["name"] for d in batch) == ["alice", "bob"]
        # find by generated _id
        r = _find(client, "people", {"_id": batch[0]["_id"]})
        assert len(r["cursor"]["firstBatch"]) == 1
    finally:
        client.close()


def test_find_filters(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "f", [{"a": 1, "b": {"c": 2}, "arr": [10, 20]},
                              {"a": 2}, {"a": 3, "n": None}])
        assert len(_find(client, "f", {"a": 1})["cursor"]["firstBatch"]) == 1
        assert len(_find(client, "f", {"a": {"$gt": 1}})
                   ["cursor"]["firstBatch"]) == 2
        assert len(_find(client, "f", {"a": {"$in": [1, 3]}})
                   ["cursor"]["firstBatch"]) == 2
        assert len(_find(client, "f", {"b.c": 2})
                   ["cursor"]["firstBatch"]) == 1
        assert len(_find(client, "f", {"arr.0": 10})
                   ["cursor"]["firstBatch"]) == 1
        # {n: null} matches null and missing (MongoDB semantics): all 3
        assert len(_find(client, "f", {"n": None})
                   ["cursor"]["firstBatch"]) == 3
        assert len(_find(client, "f", {"n": {"$exists": True}})
                   ["cursor"]["firstBatch"]) == 1
        assert len(_find(client, "f", {"$or": [{"a": 1}, {"a": 2}]})
                   ["cursor"]["firstBatch"]) == 2
        assert len(_find(client, "f", {"a": {"$ne": 1}})
                   ["cursor"]["firstBatch"]) == 2
    finally:
        client.close()


def test_find_sort_skip_limit_projection(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "s", [{"n": i, "m": i % 2} for i in range(5)])
        r = _find(client, "s", sort={"n": -1}, limit=2)
        assert [d["n"] for d in r["cursor"]["firstBatch"]] == [4, 3]
        r = _find(client, "s", sort={"n": 1}, skip=1, limit=2)
        assert [d["n"] for d in r["cursor"]["firstBatch"]] == [1, 2]
        # skip without limit (SQLite needs LIMIT -1 OFFSET n)
        r = _find(client, "s", sort={"n": 1}, skip=3)
        assert [d["n"] for d in r["cursor"]["firstBatch"]] == [3, 4]
        r = _find(client, "s", {"n": 0}, projection={"n": 1, "_id": 0})
        assert r["cursor"]["firstBatch"] == [{"n": 0}]
        r = _find(client, "s", {"n": 0}, projection={"m": 0})
        assert set(r["cursor"]["firstBatch"][0]) == {"_id", "n"}
    finally:
        client.close()


def test_update_set_unset_replacement(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "u", [{"a": 1, "b": 2}, {"a": 2, "b": 3}])
        r = client.command({"update": "u", "$db": "testdb", "updates": [
            {"q": {"a": 1}, "u": {"$set": {"c": 9}, "$unset": {"b": ""}}}]})
        assert r["n"] == 1 and r["nModified"] == 1
        d = _find(client, "u", {"a": 1})["cursor"]["firstBatch"][0]
        assert d["c"] == 9 and "b" not in d
        # replacement keeps _id, drops other fields
        before = _find(client, "u", {"a": 2})["cursor"]["firstBatch"][0]
        r = client.command({"update": "u", "$db": "testdb", "updates": [
            {"q": {"a": 2}, "u": {"z": 5}}]})
        assert r["n"] == 1
        after = _find(client, "u", {"z": 5})["cursor"]["firstBatch"][0]
        assert after["_id"] == before["_id"] and "a" not in after
        # single update touches only one match
        r = client.command({"update": "u", "$db": "testdb", "updates": [
            {"q": {}, "u": {"$set": {"x": 1}}}]})
        assert r["n"] == 1
    finally:
        client.close()


def test_delete_one_and_many(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "d", [{"a": i} for i in range(4)])
        r = client.command({"delete": "d", "$db": "testdb", "deletes": [
            {"q": {"a": {"$gte": 2}}, "limit": 1}]})
        assert r["n"] == 1
        assert len(_find(client, "d")["cursor"]["firstBatch"]) == 3
        r = client.command({"delete": "d", "$db": "testdb",
                            "deletes": [{"q": {}, "limit": 0}]})
        assert r["n"] == 3
        assert _find(client, "d")["cursor"]["firstBatch"] == []
    finally:
        client.close()


def test_duplicate_key_error(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        oid = ObjectId.generate()
        assert _insert(client, "k", [{"_id": oid, "v": 1}])["n"] == 1
        r = _insert(client, "k", [{"_id": oid, "v": 2}])
        assert r["ok"] == 0.0 and r["code"] == 11000
        assert r["codeName"] == "DuplicateKey"
        # non-ObjectId _id types work too
        assert _insert(client, "k", [{"_id": 7, "v": 1}])["n"] == 1
        r = _insert(client, "k", [{"_id": 7, "v": 2}])
        assert r["code"] == 11000
        assert len(_find(client, "k", {"_id": 7})
                   ["cursor"]["firstBatch"]) == 1
    finally:
        client.close()


def test_cursor_getmore_and_kill(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "c", [{"n": i} for i in range(5)])
        r = _find(client, "c", sort={"n": 1}, batchSize=2)
        cur = r["cursor"]
        assert len(cur["firstBatch"]) == 2 and cur["id"] != 0
        assert cur["ns"] == "testdb.c"
        total = len(cur["firstBatch"])
        cid = cur["id"]
        while cid:
            r = client.command({"getMore": cid, "collection": "c",
                                "$db": "testdb", "batchSize": 2})
            cur = r["cursor"]
            total += len(cur["nextBatch"])
            cid = cur["id"]
        assert total == 5
        # killCursors then getMore -> CursorNotFound
        r = _find(client, "c", batchSize=1)
        cid = r["cursor"]["id"]
        r = client.command({"killCursors": "c", "$db": "testdb",
                            "cursors": [cid, 999]})
        assert r["cursorsKilled"] == [cid] and r["cursorsNotFound"] == [999]
        r = client.command({"getMore": cid, "collection": "c",
                            "$db": "testdb"})
        assert r["code"] == 43 and r["codeName"] == "CursorNotFound"
    finally:
        client.close()


def test_list_commands(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "zz", [{"a": 1}])
        r = client.command({"listCollections": 1, "$db": "testdb"})
        names = [d["name"] for d in r["cursor"]["firstBatch"]]
        assert "zz" in names and "items" in names
        assert all(d["type"] == "collection"
                   for d in r["cursor"]["firstBatch"])
        r = client.command({"listDatabases": 1, "$db": "admin"})
        assert any(d["name"] == "testdb" for d in r["databases"])
    finally:
        client.close()


def test_missing_collection_and_database(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        # missing collection: empty find, zero-count writes (MongoDB semantics)
        r = _find(client, "nope")
        assert r["cursor"]["firstBatch"] == [] and r["cursor"]["id"] == 0
        r = client.command({"update": "nope", "$db": "testdb", "updates": [
            {"q": {}, "u": {"$set": {"a": 1}}}]})
        assert r["n"] == 0
        r = client.command({"delete": "nope", "$db": "testdb",
                            "deletes": [{"q": {}, "limit": 0}]})
        assert r["n"] == 0
        # unknown database -> NamespaceNotFound
        r = _find(client, "c", db="nodb")
        assert r["code"] == 26 and r["codeName"] == "NamespaceNotFound"
    finally:
        client.close()


def test_unsupported_shapes_clean_errors(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "e", [{"a": 1}])
        for cmd in (
                {"find": "e", "$db": "testdb",
                 "filter": {"a": {"$regex": "^x"}}},
                {"find": "e", "$db": "testdb", "filter": {"a": {"b": 1}}},
                {"find": "e", "$db": "testdb", "filter": {"a": [1]}},
                {"find": "e", "$db": "testdb",
                 "projection": {"a": 1, "b": 0}},
                {"update": "e", "$db": "testdb", "updates": [
                    {"q": {}, "u": {"$set": {"a": 1}}, "upsert": True}]},
                {"update": "e", "$db": "testdb", "updates": [
                    {"q": {}, "u": {"$set": {"a": 1}}, "multi": True}]},
                {"update": "e", "$db": "testdb", "updates": [
                    {"q": {}, "u": {"$inc": {"a": 1}}}]},
        ):
            r = client.command(cmd)
            assert r["ok"] == 0.0 and r["code"] == 2, cmd
    finally:
        client.close()


def test_extjson_types_through_wire(mongo_served):
    """ObjectId / datetime / binary / regex / uuid round-trip storage."""
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        oid = ObjectId.generate()
        when = dt.datetime(2024, 5, 6, 7, 8, 9, 123000,
                           tzinfo=dt.timezone.utc)
        uid = uuid.UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
        _insert(client, "t", [{"_id": oid, "when": when, "blob": b"\x01\x02",
                               "re": Regex("^x", "i"), "uid": uid}])
        d = _find(client, "t", {"_id": oid})["cursor"]["firstBatch"][0]
        assert d["when"] == when
        assert d["blob"] == b"\x01\x02"
        assert d["re"] == Regex("^x", "i")
        assert d["uid"] == uid
        # filter through the wrapper sub-paths
        assert len(_find(client, "t", {"when": when})
                   ["cursor"]["firstBatch"]) == 1
    finally:
        client.close()
