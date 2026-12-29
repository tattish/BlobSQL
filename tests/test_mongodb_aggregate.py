"""MongoDB wire frontend, phase 3 (aggregation) - tests.

Covers the pipeline stages (serve/aggregate.py) as units and the
aggregate command through the raw-socket MongoClient helper,
including cursor batching and clean errors for deferred stages.
Real-pymongo integration runs dev-only in WSL.
"""

import pytest

from blobsql.serve.aggregate import run_pipeline, validate_pipeline
from blobsql.serve.bson import ObjectId
from blobsql.serve.mql import MqlError, matches_filter

from test_mongodb import MongoClient, mongo_served  # noqa: F401 (fixture)
from test_mongodb_crud import _find, _insert  # noqa: F401 (helpers)


def _agg(client, coll, pipeline, db="testdb", **kw):
    cmd = {"aggregate": coll, "$db": db, "pipeline": pipeline}
    cmd.update(kw)
    return client.command(cmd)


# -- unit: matches_filter (Python-side MQL semantics) --------------------------------

def test_matches_filter_basics():
    doc = {"a": 1, "b": {"c": 2}, "arr": [1, 2], "n": None}
    assert matches_filter(doc, {})
    assert matches_filter(doc, {"a": 1})
    assert not matches_filter(doc, {"a": 2})
    assert matches_filter(doc, {"b.c": 2})
    assert matches_filter(doc, {"arr.0": 1})
    assert matches_filter(doc, {"n": None})       # null matches null
    assert matches_filter(doc, {"zz": None})      # ...and missing
    assert not matches_filter(doc, {"zz": 1})
    assert matches_filter(doc, {"a": {"$gt": 0, "$lt": 2}})
    assert matches_filter(doc, {"a": {"$ne": 2}})
    assert matches_filter(doc, {"zz": {"$ne": 2}})  # $ne matches missing
    assert matches_filter(doc, {"a": {"$in": [1, 3]}})
    assert matches_filter(doc, {"zz": {"$exists": False}})
    assert matches_filter(doc, {"arr": {"$size": 2}})
    assert matches_filter(doc, {"arr": {"$all": [1, 2]}})
    assert matches_filter(doc, {"arr": {"$elemMatch": {"$gte": 2}}})
    assert matches_filter(doc, {"$or": [{"a": 9}, {"b.c": 2}]})
    assert not matches_filter(doc, {"$nor": [{"a": 1}]})
    assert matches_filter(doc, {"b": {"c": 2}})   # deep subdoc equality


def test_matches_filter_unsupported():
    with pytest.raises(MqlError):
        matches_filter({"a": 1}, {"a": {"$where": "x"}})


# -- unit: pipeline stages --------------------------------------------------------------

DOCS = [
    {"_id": 1, "g": "a", "v": 10, "tags": ["x", "y"]},
    {"_id": 2, "g": "a", "v": 20, "tags": ["y"]},
    {"_id": 3, "g": "b", "v": 30, "tags": []},
]


def test_pipeline_match_project():
    out = run_pipeline(DOCS, [{"$match": {"g": "a"}},
                              {"$project": {"v": 1, "_id": 0}}])
    assert out == [{"v": 10}, {"v": 20}]


def test_pipeline_group_accumulators():
    out = run_pipeline(DOCS, [{"$group": {
        "_id": "$g",
        "total": {"$sum": "$v"},
        "avg": {"$avg": "$v"},
        "mn": {"$min": "$v"},
        "mx": {"$max": "$v"},
        "first": {"$first": "$v"},
        "last": {"$last": "$v"},
        "n": {"$count": {}},
        "pushed": {"$push": "$v"},
        "uniq": {"$addToSet": "$g"},
    }}])
    assert out == [
        {"_id": "a", "total": 30, "avg": 15.0, "mn": 10, "mx": 20,
         "first": 10, "last": 20, "n": 2, "pushed": [10, 20],
         "uniq": ["a"]},
        {"_id": "b", "total": 30, "avg": 30.0, "mn": 30, "mx": 30,
         "first": 30, "last": 30, "n": 1, "pushed": [30], "uniq": ["b"]},
    ]


def test_pipeline_group_null_id_and_compound():
    out = run_pipeline(DOCS, [{"$group": {"_id": None, "n": {"$count": {}}}}])
    assert out == [{"_id": None, "n": 3}]
    out = run_pipeline(DOCS, [{"$group": {"_id": {"g": "$g", "v": "$v"},
                                         "n": {"$count": {}}}}])
    assert len(out) == 3 and out[0]["_id"] == {"g": "a", "v": 10}


def test_pipeline_sort_skip_limit_count():
    out = run_pipeline(DOCS, [{"$sort": {"v": -1}}, {"$skip": 1},
                              {"$limit": 1}])
    assert [d["_id"] for d in out] == [2]
    out = run_pipeline(DOCS, [{"$count": "total"}])
    assert out == [{"total": 3}]


def test_pipeline_unwind():
    out = run_pipeline(DOCS, [{"$unwind": "$tags"}])
    assert [d["_id"] for d in out] == [1, 1, 2]  # empty array dropped
    out = run_pipeline(DOCS, [{"$unwind": {"path": "$tags",
                                           "preserveNullAndEmptyArrays": True}}])
    assert [d["_id"] for d in out] == [1, 1, 2, 3]
    out = run_pipeline(DOCS, [{"$unwind": {"path": "$tags",
                                           "includeArrayIndex": "i"}}])
    assert [d["i"] for d in out] == [0, 1, 0]


def test_pipeline_add_fields_and_computed_project():
    out = run_pipeline(DOCS, [{"$addFields": {"double": "$v"}},
                              {"$project": {"w": "$double", "_id": 0}}])
    assert out == [{"w": 10}, {"w": 20}, {"w": 30}]


def test_pipeline_unknown_stage_and_bad_specs():
    with pytest.raises(MqlError):
        validate_pipeline([{"$lookup": {}}])
    with pytest.raises(MqlError):
        validate_pipeline([{"$facet": {}}])
    with pytest.raises(MqlError):
        validate_pipeline([{"$match": {}, "$limit": 1}])
    with pytest.raises(MqlError):
        run_pipeline(DOCS, [{"$group": {"total": {"$sum": "$v"}}}])  # no _id
    with pytest.raises(MqlError):
        run_pipeline(DOCS, [{"$group": {"_id": "$g",
                                       "x": {"$stdDev": "$v"}}}])
    with pytest.raises(MqlError):
        run_pipeline(DOCS, [{"$project": {"x": {"$add": [1, 2]}}}])
    with pytest.raises(MqlError):
        run_pipeline(DOCS, [{"$limit": 0}])


# -- wire: aggregate command ------------------------------------------------------------

def test_aggregate_match_group_wire(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "agg", [{"g": "a", "v": 10}, {"g": "a", "v": 20},
                                {"g": "b", "v": 30}])
        r = _agg(client, "agg", [
            {"$match": {"v": {"$gte": 20}}},
            {"$group": {"_id": "$g", "total": {"$sum": "$v"},
                        "n": {"$count": {}}}},
            {"$sort": {"total": -1}},
        ])
        assert r["ok"] == 1.0
        batch = r["cursor"]["firstBatch"]
        assert batch == [{"_id": "b", "total": 30, "n": 1},
                         {"_id": "a", "total": 20, "n": 1}]
        assert r["cursor"]["ns"] == "testdb.agg"
    finally:
        client.close()


def test_aggregate_unwind_count_wire(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "agg2", [{"tags": ["x", "y"]}, {"tags": ["z"]},
                                 {"tags": []}])
        r = _agg(client, "agg2", [{"$unwind": "$tags"},
                                  {"$group": {"_id": "$tags",
                                              "n": {"$count": {}}}},
                                  {"$sort": {"n": -1, "_id": 1}}])
        assert r["cursor"]["firstBatch"] == [
            {"_id": "x", "n": 1}, {"_id": "y", "n": 1}, {"_id": "z", "n": 1}]
        r = _agg(client, "agg2", [{"$count": "total"}])
        assert r["cursor"]["firstBatch"] == [{"total": 3}]
    finally:
        client.close()


def test_aggregate_cursor_batching(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "agg3", [{"n": i} for i in range(5)])
        r = _agg(client, "agg3", [{"$sort": {"n": 1}}], batchSize=2)
        cur = r["cursor"]
        assert len(cur["firstBatch"]) == 2 and cur["id"] != 0
        total = len(cur["firstBatch"])
        cid = cur["id"]
        while cid:
            r = client.command({"getMore": cid, "collection": "agg3",
                                "$db": "testdb", "batchSize": 2})
            cur = r["cursor"]
            total += len(cur["nextBatch"])
            cid = cur["id"]
        assert total == 5
    finally:
        client.close()


def test_aggregate_deferred_stages_clean_errors(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        _insert(client, "agg4", [{"a": 1}])
        for stage in ({"$lookup": {"from": "x"}}, {"$facet": {}},
                      {"$out": "other"}, {"$graphLookup": {}}):
            r = _agg(client, "agg4", [stage])
            assert r["ok"] == 0.0 and r["code"] == 2, stage
        # missing collection aggregates to empty (or $count -> 0)
        r = _agg(client, "nope", [{"$count": "n"}])
        assert r["cursor"]["firstBatch"] == [{"n": 0}]
    finally:
        client.close()
