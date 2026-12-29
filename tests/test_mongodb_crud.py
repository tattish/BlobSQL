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
from blobsql.serve.mql import (MqlError, apply_projection, apply_update,
                               dumps_document, id_column_value,
                               loads_document, translate_filter,
                               translate_sort, upsert_base)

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
    for bad in ({"a": {"$where": "x"}}, {"$where": "x"},
                {"a": {"$regex": 5}}, {"a": {"$size": "x"}},
                {"a": {"$all": [{"b": 1}]}}, {"a": {"$options": "i"}},
                {"a": {"$regex": "("}}):  # invalid pattern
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
    # dotted paths are supported (phase 2)
    nested = {"_id": 1, "a": {"b": 2, "c": 3}}
    assert apply_projection(nested, {"a.b": 1, "_id": 0}) == {"a": {"b": 2}}
    assert apply_projection(nested, {"a.c": 0}) == {"_id": 1, "a": {"b": 2}}


def test_apply_update_operators():
    doc = {"_id": 1, "a": 1, "b": {"c": 2}, "arr": [1, 2, 2], "n": 5}
    # $set with dotted path, $unset
    new = apply_update(doc, {"$set": {"x": 9, "b.d": 3}, "$unset": {"a": ""}})
    assert new == {"_id": 1, "b": {"c": 2, "d": 3}, "arr": [1, 2, 2],
                   "n": 5, "x": 9}
    assert doc["a"] == 1  # input not mutated
    # $inc: existing, missing (created), non-numeric (error)
    new = apply_update(doc, {"$inc": {"n": 2, "fresh": 1}})
    assert new["n"] == 7 and new["fresh"] == 1
    with pytest.raises(MqlError):
        apply_update({"s": "x"}, {"$inc": {"s": 1}})
    # $push / $each
    new = apply_update(doc, {"$push": {"arr": 3}})
    assert new["arr"] == [1, 2, 2, 3]
    new = apply_update(doc, {"$push": {"arr": {"$each": [7, 8]}}})
    assert new["arr"] == [1, 2, 2, 7, 8]
    new = apply_update({}, {"$push": {"new": 1}})
    assert new["new"] == [1]
    # $addToSet: dedup
    new = apply_update(doc, {"$addToSet": {"arr": 2}})
    assert new["arr"] == [1, 2, 2]
    new = apply_update(doc, {"$addToSet": {"arr": 9}})
    assert new["arr"] == [1, 2, 2, 9]
    # $pull: equality, operator condition, subdocument condition
    new = apply_update(doc, {"$pull": {"arr": 2}})
    assert new["arr"] == [1]
    new = apply_update({"arr": [1, 5, 9]}, {"$pull": {"arr": {"$gte": 5}}})
    assert new["arr"] == [1]
    new = apply_update({"arr": [{"a": 1}, {"a": 2}]},
                       {"$pull": {"arr": {"a": 2}}})
    assert new["arr"] == [{"a": 1}]
    # replacement keeps _id, refuses to change it
    new = apply_update(doc, {"z": 5})
    assert new == {"_id": 1, "z": 5}
    with pytest.raises(MqlError):
        apply_update(doc, {"_id": 2, "z": 5})
    # _id modification refused, unknown operators refused
    for bad in ({"$set": {"_id": 9}}, {"$rename": {"a": "b"}},
                {"$push": {"arr": {"$position": 0}}}):
        with pytest.raises(MqlError):
            apply_update(doc, bad)


def test_upsert_base():
    assert upsert_base({"a": 1, "b": {"$gt": 2}, "$or": [{"c": 3}]}) == \
        {"a": 1}
    assert upsert_base({"x.y": 5}) == {"x": {"y": 5}}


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
                 "filter": {"a": {"$where": "x"}}},
                {"find": "e", "$db": "testdb",
                 "projection": {"a": 1, "b": 0}},
                {"update": "e", "$db": "testdb", "updates": [
                    {"q": {}, "u": {"$rename": {"a": "b"}}}]},
                {"update": "e", "$db": "testdb", "updates": [
                    {"q": {}, "u": {"$set": {"_id": 9}}}]},
                {"update": "e", "$db": "testdb", "updates": [
                    {"q": {}}]},  # missing 'u'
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


# -- wire: phase 2 (query depth, update operators, upsert, create) -----------------

def test_regex_filter(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "r", [{"name": "alice"}, {"name": "Bob"},
                              {"name": "carol"}, {"n": 5}])
        r = _find(client, "r", {"name": {"$regex": "^a"}})
        assert [d["name"] for d in r["cursor"]["firstBatch"]] == ["alice"]
        r = _find(client, "r", {"name": {"$regex": "^b", "$options": "i"}})
        assert [d["name"] for d in r["cursor"]["firstBatch"]] == ["Bob"]
        # BSON Regex value works as a filter too
        r = _find(client, "r", {"name": Regex("Carol", "i")})
        assert [d["name"] for d in r["cursor"]["firstBatch"]] == ["carol"]
        # non-string fields never match
        r = _find(client, "r", {"n": {"$regex": "5"}})
        assert r["cursor"]["firstBatch"] == []
        # invalid pattern -> clean BadValue
        r = _find(client, "r", {"name": {"$regex": "("}})
        assert r["code"] == 2
    finally:
        client.close()


def test_elemmatch_all_size(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "a", [
            {"tags": ["red", "blue"], "scores": [1, 5, 9],
             "items": [{"q": 1}, {"q": 2}]},
            {"tags": ["red"], "scores": [2], "items": [{"q": 3}]},
            {"tags": "red"},  # non-array field
        ])
        # $elemMatch with field condition and with operator condition
        r = _find(client, "a", {"items": {"$elemMatch": {"q": 2}}})
        assert len(r["cursor"]["firstBatch"]) == 1
        r = _find(client, "a", {"scores": {"$elemMatch": {"$gte": 5}}})
        assert len(r["cursor"]["firstBatch"]) == 1
        # $all
        r = _find(client, "a", {"tags": {"$all": ["red", "blue"]}})
        assert len(r["cursor"]["firstBatch"]) == 1
        r = _find(client, "a", {"tags": {"$all": ["red", "green"]}})
        assert r["cursor"]["firstBatch"] == []
        # $size
        r = _find(client, "a", {"scores": {"$size": 3}})
        assert len(r["cursor"]["firstBatch"]) == 1
        r = _find(client, "a", {"scores": {"$size": 1}})
        assert len(r["cursor"]["firstBatch"]) == 1
        # non-array fields never match $size/$all/$elemMatch
        r = _find(client, "a", {"tags": {"$size": 1}})
        assert len(r["cursor"]["firstBatch"]) == 1  # only {"tags": ["red"]}
    finally:
        client.close()


def test_subdocument_and_array_equality(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "s", [{"a": {"b": 1, "c": 2}, "arr": [1, 2]},
                              {"a": {"b": 1}, "arr": [1]}])
        r = _find(client, "s", {"a": {"b": 1, "c": 2}})
        assert len(r["cursor"]["firstBatch"]) == 1
        r = _find(client, "s", {"a": {"b": 1}})
        assert len(r["cursor"]["firstBatch"]) == 1
        r = _find(client, "s", {"arr": [1, 2]})
        assert len(r["cursor"]["firstBatch"]) == 1
        r = _find(client, "s", {"arr": [1]})
        assert len(r["cursor"]["firstBatch"]) == 1
    finally:
        client.close()


def test_dotted_projection(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "p", [{"a": {"b": 1, "c": 2}, "d": 3}])
        r = _find(client, "p", projection={"a.b": 1, "_id": 0})
        assert r["cursor"]["firstBatch"] == [{"a": {"b": 1}}]
        r = _find(client, "p", projection={"a.c": 0})
        d = r["cursor"]["firstBatch"][0]
        assert d["a"] == {"b": 1} and d["d"] == 3
    finally:
        client.close()


def test_update_operators_wire(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "u2", [{"n": 1, "arr": [1, 2], "tags": ["a"]}])
        r = client.command({"update": "u2", "$db": "testdb", "updates": [
            {"q": {"n": 1}, "u": {"$inc": {"n": 4},
                                   "$push": {"arr": 3},
                                   "$addToSet": {"tags": "a"}}}]})
        assert r["n"] == 1
        d = _find(client, "u2")["cursor"]["firstBatch"][0]
        assert d["n"] == 5 and d["arr"] == [1, 2, 3] and d["tags"] == ["a"]
        r = client.command({"update": "u2", "$db": "testdb", "updates": [
            {"q": {"n": 5}, "u": {"$pull": {"arr": {"$gte": 2}},
                                   "$addToSet": {"tags": "b"}}}]})
        assert r["n"] == 1
        d = _find(client, "u2")["cursor"]["firstBatch"][0]
        assert d["arr"] == [1] and d["tags"] == ["a", "b"]
    finally:
        client.close()


def test_multi_update_and_upsert(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "m", [{"g": 1, "v": 0}, {"g": 1, "v": 0},
                              {"g": 2, "v": 0}])
        # multi update touches all matches
        r = client.command({"update": "m", "$db": "testdb", "updates": [
            {"q": {"g": 1}, "u": {"$set": {"v": 9}}, "multi": True}]})
        assert r["n"] == 2
        assert len(_find(client, "m", {"v": 9})["cursor"]["firstBatch"]) == 2
        # single update still touches one
        r = client.command({"update": "m", "$db": "testdb", "updates": [
            {"q": {"g": 1}, "u": {"$set": {"v": 7}}}]})
        assert r["n"] == 1
        # upsert inserts when nothing matches
        r = client.command({"update": "m", "$db": "testdb", "updates": [
            {"q": {"g": 3}, "u": {"$set": {"v": 5}}, "upsert": True}]})
        assert r["n"] == 1 and len(r["upserted"]) == 1
        assert r["upserted"][0]["index"] == 0
        d = _find(client, "m", {"g": 3})["cursor"]["firstBatch"][0]
        assert d["v"] == 5 and isinstance(d["_id"], ObjectId)
        # upsert with _id from the query
        r = client.command({"update": "m", "$db": "testdb", "updates": [
            {"q": {"_id": 42, "g": 4}, "u": {"$set": {"v": 1}},
             "upsert": True}]})
        assert r["upserted"][0]["_id"] == 42
        # upsert into a missing collection creates it
        r = client.command({"update": "brandnew", "$db": "testdb",
                            "updates": [{"q": {"a": 1},
                                         "u": {"$set": {"b": 2}},
                                         "upsert": True}]})
        assert r["n"] == 1
        assert len(_find(client, "brandnew")["cursor"]["firstBatch"]) == 1
        # no match without upsert -> n=0
        r = client.command({"update": "m", "$db": "testdb", "updates": [
            {"q": {"g": 99}, "u": {"$set": {"v": 1}}}]})
        assert r["n"] == 0
    finally:
        client.close()


def test_create_command(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        r = client.command({"create": "made", "$db": "testdb"})
        assert r == {"ok": 1.0}
        # visible via listCollections and usable immediately
        r = client.command({"listCollections": 1, "$db": "testdb"})
        assert "made" in [d["name"] for d in r["cursor"]["firstBatch"]]
        assert _insert(client, "made", [{"a": 1}])["n"] == 1
        # existing collection -> NamespaceExists (48)
        r = client.command({"create": "made", "$db": "testdb"})
        assert r["code"] == 48 and r["codeName"] == "NamespaceExists"
        # unsupported options refused
        r = client.command({"create": "c2", "$db": "testdb",
                            "capped": True})
        assert r["code"] == 2
        # unknown database
        r = client.command({"create": "c3", "$db": "nodb"})
        assert r["code"] == 26
    finally:
        client.close()
