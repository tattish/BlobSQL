"""Array SQL surface through the pgwire frontend (phase 3).

Covers the quote-aware rewrite pass (serve/arraysql.py): subscripts,
ANY/ALL comparisons, unnest in FROM position, ARRAY[...] literals, and
the @>/<@/&& containment operators, plus the registered array functions
(array_length, cardinality, array_position, array_to_string,
string_to_array, array_cat/append/prepend/remove, pg_arr_contains...).

Documented gaps (by design, clean 0A000 where applicable): = ALL and
!= ANY are refused; subscripts must be integer literals; slices are
refused; unnest is FROM-position only; || is not rewritten (SQLite
string concat - use array_cat); function results that are arrays come
back as PG literal text with text OID; boolean function results are
1/0 integers.
"""

import sqlite3

import pytest

from blobsql.serve import Backend, Server, UnsupportedStatement
from blobsql.serve.arraysql import (register_array_functions,
                                    rewrite_array_sql)
from blobsql.serve.pgwire import PGHandler

from test_pgwire import PGClient, PgError, _seed_container

OID_INT8 = 20
OID_INT8_ARR = 1016
OID_TEXT_ARR = 1009


@pytest.fixture()
def arr_served(tmp_path):
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust")
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    yield c, port
    server.stop()


# -- unit: rewrite pass -------------------------------------------------------

@pytest.mark.parametrize("sql,expected", [
    ("SELECT arr[1] FROM t",
     "SELECT json_extract(arr_json(arr), '$[0]') FROM t"),
    ("SELECT arr[2] FROM t",
     "SELECT json_extract(arr_json(arr), '$[1]') FROM t"),
    ("SELECT t.arr[1] FROM t",
     "SELECT json_extract(arr_json(t.arr), '$[0]') FROM t"),
    ("SELECT arr[1][2] FROM t",
     "SELECT json_extract(arr_json(arr), '$[0][1]') FROM t"),
    ("SELECT arr[0] FROM t", "SELECT NULL FROM t"),
    ("SELECT arr[-1] FROM t", "SELECT NULL FROM t"),
    ("SELECT * FROM t WHERE x = ANY(arr)",
     "SELECT * FROM t WHERE x IN (SELECT value FROM "
     "json_each(arr_json(arr)))"),
    ("SELECT * FROM t WHERE x != ALL(arr)",
     "SELECT * FROM t WHERE x NOT IN (SELECT value FROM "
     "json_each(arr_json(arr)))"),
    ("SELECT * FROM t WHERE x < ANY(arr)",
     "SELECT * FROM t WHERE x < (SELECT max(value) FROM "
     "json_each(arr_json(arr)))"),
    ("SELECT * FROM t WHERE x > ALL(arr)",
     "SELECT * FROM t WHERE x > (SELECT max(value) FROM "
     "json_each(arr_json(arr)))"),
    ("SELECT * FROM t WHERE x >= ANY(arr)",
     "SELECT * FROM t WHERE x >= (SELECT min(value) FROM "
     "json_each(arr_json(arr)))"),
    ("SELECT value FROM unnest(arr)",
     "SELECT value FROM json_each(arr_json(arr))"),
    ("SELECT value FROM t, unnest(t.arr)",
     "SELECT value FROM t, json_each(arr_json(t.arr))"),
    ("INSERT INTO t VALUES (ARRAY[1,2,3])",
     "INSERT INTO t VALUES ('{1,2,3}')"),
    ("INSERT INTO t VALUES (ARRAY['a','b c',NULL])",
     "INSERT INTO t VALUES ('{a,\"b c\",NULL}')"),
    ("SELECT * FROM t WHERE arr @> ARRAY[1,2]",
     "SELECT * FROM t WHERE pg_arr_contains(arr_json(arr), "
     "arr_json('{1,2}'))"),
    ("SELECT * FROM t WHERE arr @> other",
     "SELECT * FROM t WHERE pg_arr_contains(arr_json(arr), "
     "arr_json(other))"),
    ("SELECT * FROM t WHERE arr <@ '{1,2}'",
     "SELECT * FROM t WHERE pg_arr_contained(arr_json(arr), "
     "arr_json('{1,2}'))"),
    ("SELECT * FROM t WHERE arr && other",
     "SELECT * FROM t WHERE pg_arr_overlap(arr_json(arr), "
     "arr_json(other))"),
    ("SELECT * FROM t WHERE t.arr @> (SELECT arr FROM u)",
     "SELECT * FROM t WHERE pg_arr_contains(arr_json(t.arr), "
     "arr_json((SELECT arr FROM u)))"),
    # passthrough
    ("CREATE TABLE t (a int[])", "CREATE TABLE t (a int[])"),
    ("SELECT '{1,2}' AS s", "SELECT '{1,2}' AS s"),
    ("SELECT * FROM t WHERE x IN (1,2)", "SELECT * FROM t WHERE x IN (1,2)"),
    ("SELECT CAST(x AS int[]) FROM t", "SELECT CAST(x AS int[]) FROM t"),
    ("SELECT * FROM t -- arr[1] in a comment\n",
     "SELECT * FROM t -- arr[1] in a comment\n"),
])
def test_rewrite_array_sql(sql, expected):
    assert rewrite_array_sql(sql) == expected


@pytest.mark.parametrize("sql", [
    "SELECT arr[1:3] FROM t",          # slices refused
    "SELECT arr[x] FROM t",            # non-literal subscript refused
    "SELECT * FROM t WHERE x = ALL(arr)",
    "SELECT * FROM t WHERE x != ANY(arr)",
    "SELECT unnest(arr) FROM t",        # unnest outside FROM
    "INSERT INTO t VALUES (ARRAY[1, x])",
    "INSERT INTO t VALUES (ARRAY[ARRAY[1]])",
    "SELECT * FROM t WHERE 5 @> arr",   # non-column left operand
])
def test_rewrite_array_sql_refused(sql):
    with pytest.raises(UnsupportedStatement):
        rewrite_array_sql(sql)


# -- unit: registered functions ------------------------------------------------

@pytest.fixture()
def arr_conn():
    c = sqlite3.connect(":memory:")
    register_array_functions(c)
    c.execute("CREATE TABLE t (id INTEGER, arr TEXT)")
    c.execute("INSERT INTO t VALUES (1, '[1,2,3]')")
    c.execute("INSERT INTO t VALUES (2, '{4,5}')")  # lenient literal storage
    yield c
    c.close()


def _q(c, sql):
    return c.execute(sql).fetchall()


def test_arr_json_lenient(arr_conn):
    assert _q(arr_conn, "SELECT arr_json(arr) FROM t ORDER BY id") == \
        [("[1,2,3]",), ("[4,5]",)]


def test_array_functions(arr_conn):
    assert _q(arr_conn, "SELECT array_length(arr, 1) FROM t ORDER BY id") == \
        [(3,), (2,)]
    assert _q(arr_conn, "SELECT cardinality(arr) FROM t ORDER BY id") == \
        [(3,), (2,)]
    assert _q(arr_conn, "SELECT array_position(arr, 2) FROM t ORDER BY id") == \
        [(2,), (None,)]
    assert _q(arr_conn, "SELECT array_to_string(arr, '-') FROM t ORDER BY id") == \
        [("1-2-3",), ("4-5",)]
    assert _q(arr_conn, "SELECT string_to_array('a-b-c', '-')") == [("{a,b,c}",)]
    assert _q(arr_conn, "SELECT array_append(arr, 9) FROM t WHERE id = 1") == \
        [("{1,2,3,9}",)]
    assert _q(arr_conn, "SELECT array_prepend(0, arr) FROM t WHERE id = 1") == \
        [("{0,1,2,3}",)]
    assert _q(arr_conn, "SELECT array_cat(arr, arr) FROM t WHERE id = 1") == \
        [("{1,2,3,1,2,3}",)]
    assert _q(arr_conn, "SELECT array_remove(arr, 2) FROM t WHERE id = 1") == \
        [("{1,3}",)]
    assert _q(arr_conn, "SELECT array_upper(arr, 1) FROM t WHERE id = 1") == [(3,)]
    assert _q(arr_conn, "SELECT array_lower(arr, 1) FROM t WHERE id = 1") == [(1,)]


def test_containment_functions(arr_conn):
    assert _q(arr_conn, "SELECT pg_arr_contains(arr_json(arr), "
                        "arr_json('{2,3}')) FROM t ORDER BY id") == [(1,), (0,)]
    assert _q(arr_conn, "SELECT pg_arr_contained(arr_json(arr), "
                        "arr_json('{1,2,3,4}')) FROM t ORDER BY id") == \
        [(1,), (0,)]  # [4,5] is not contained: 5 is missing
    assert _q(arr_conn, "SELECT pg_arr_overlap(arr_json(arr), "
                        "arr_json('{3,9}')) FROM t ORDER BY id") == [(1,), (0,)]
    # multiset semantics: {1,1} does not contain {1,1,1}
    assert _q(arr_conn, "SELECT pg_arr_contains(arr_json('[1,1]'), "
                        "arr_json('[1,1,1]'))") == [(0,)]


def test_rewritten_sql_executes(arr_conn):
    q = lambda s: _q(arr_conn, rewrite_array_sql(s))
    assert q("SELECT id FROM t WHERE 2 = ANY(arr) ORDER BY id") == [(1,)]
    assert q("SELECT id FROM t WHERE 9 > ALL(arr) ORDER BY id") == [(1,), (2,)]
    assert q("SELECT arr[2] FROM t ORDER BY id") == [(2,), (5,)]
    assert q("SELECT id FROM t WHERE arr @> '{2,3}' ORDER BY id") == [(1,)]
    assert q("SELECT value FROM t, unnest(t.arr) ORDER BY value") == \
        [(1,), (2,), (3,), (4,), (5,)]


# -- wire -----------------------------------------------------------------------

def _setup_arr(client):
    client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, arr int8[], "
                 "grid int8[][], words text[])")
    client.execute_extended(
        "INSERT INTO t (id, arr, grid, words) VALUES ($1, $2, $3, $4)",
        [b"1", b"{1,2,3}", b"{{1,2},{3,4}}", b'{"a","b"}'],
        param_oids=[OID_INT8, OID_INT8_ARR, OID_INT8_ARR, OID_TEXT_ARR])
    client.execute_extended(
        "INSERT INTO t (id, arr, grid, words) VALUES ($1, $2, $3, $4)",
        [b"2", b"{4,5}", b"{{5,6}}", b'{"c"}'],
        param_oids=[OID_INT8, OID_INT8_ARR, OID_INT8_ARR, OID_TEXT_ARR])


def test_subscript_wire(arr_served):
    _c, port = arr_served
    client = PGClient(port)
    try:
        _setup_arr(client)
        _cols, rows, _t = client.query(
            "SELECT arr[1], arr[2], arr[3], arr[0], grid[2][1] FROM t "
            "ORDER BY id")
        # row 2's grid is {{5,6}}: grid[2][1] is out of range -> NULL
        assert rows == [[b"1", b"2", b"3", None, b"3"],
                        [b"4", b"5", None, None, None]]
        _cols, rows, _t = client.query(
            "SELECT id FROM t WHERE arr[2] = 5")
        assert rows == [[b"2"]]
    finally:
        client.close()


def test_any_all_wire(arr_served):
    _c, port = arr_served
    client = PGClient(port)
    try:
        _setup_arr(client)
        _cols, rows, _t = client.query(
            "SELECT id FROM t WHERE 2 = ANY(arr) ORDER BY id")
        assert rows == [[b"1"]]
        _cols, rows, _t = client.query(
            "SELECT id FROM t WHERE 9 > ALL(arr) ORDER BY id")
        assert rows == [[b"1"], [b"2"]]
        _cols, rows, _t = client.query(
            "SELECT id FROM t WHERE 9 > ANY(arr) ORDER BY id")
        assert rows == [[b"1"], [b"2"]]
        with pytest.raises(PgError) as err:
            client.query("SELECT id FROM t WHERE id = ALL(arr)")
        assert err.value.code == "0A000"
        with pytest.raises(PgError) as err2:
            client.query("SELECT id FROM t WHERE id != ANY(arr)")
        assert err2.value.code == "0A000"
    finally:
        client.close()


def test_containment_wire(arr_served):
    _c, port = arr_served
    client = PGClient(port)
    try:
        _setup_arr(client)
        _cols, rows, _t = client.query(
            "SELECT id FROM t WHERE arr @> '{2,3}' ORDER BY id")
        assert rows == [[b"1"]]
        _cols, rows, _t = client.query(
            "SELECT id FROM t WHERE arr && '{5,9}' ORDER BY id")
        assert rows == [[b"2"]]
        _cols, rows, _t = client.query(
            "SELECT id FROM t WHERE arr <@ '{1,2,3,4,5}' ORDER BY id")
        assert rows == [[b"1"], [b"2"]]
        _cols, rows, _t = client.query(
            "SELECT id FROM t WHERE arr @> ARRAY[4,5] ORDER BY id")
        assert rows == [[b"2"]]
    finally:
        client.close()


def test_array_literal_wire(arr_served):
    _c, port = arr_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE t2 (id INTEGER PRIMARY KEY, arr int8[])")
        client.query("INSERT INTO t2 VALUES (1, ARRAY[1,2,3])")
        client.query("INSERT INTO t2 VALUES (2, ARRAY[4,NULL])")
        _cols, rows, _t = client.query("SELECT arr FROM t2 ORDER BY id")
        assert rows == [[b"{1,2,3}"], [b"{4,NULL}"]]
        with pytest.raises(PgError) as err:
            client.query("INSERT INTO t2 VALUES (3, ARRAY[1, id])")
        assert err.value.code == "0A000"
    finally:
        client.close()


def test_unnest_wire(arr_served):
    _c, port = arr_served
    client = PGClient(port)
    try:
        _setup_arr(client)
        _cols, rows, _t = client.query(
            "SELECT value FROM t, unnest(t.arr) ORDER BY value")
        assert rows == [[b"1"], [b"2"], [b"3"], [b"4"], [b"5"]]
        with pytest.raises(PgError) as err:
            client.query("SELECT unnest(arr) FROM t")
        assert err.value.code == "0A000"
    finally:
        client.close()


def test_functions_wire(arr_served):
    _c, port = arr_served
    client = PGClient(port)
    try:
        _setup_arr(client)
        _cols, rows, _t = client.query(
            "SELECT array_length(arr, 1), cardinality(arr), "
            "array_position(arr, 2), array_to_string(arr, '-') "
            "FROM t ORDER BY id")
        assert rows == [[b"3", b"3", b"2", b"1-2-3"],
                        [b"2", b"2", None, b"4-5"]]
        _cols, rows, _t = client.query("SELECT string_to_array('a-b', '-')")
        assert rows == [[b"{a,b}"]]
        client.query("UPDATE t SET arr = array_append(arr, 9) WHERE id = 1")
        _cols, rows, _t = client.query("SELECT arr FROM t WHERE id = 1")
        assert rows == [[b"{1,2,3,9}"]]
        client.query("UPDATE t SET arr = array_remove(arr, 9) WHERE id = 1")
        _cols, rows, _t = client.query("SELECT arr FROM t WHERE id = 1")
        assert rows == [[b"{1,2,3}"]]
    finally:
        client.close()


def test_slice_refused_wire(arr_served):
    _c, port = arr_served
    client = PGClient(port)
    try:
        _setup_arr(client)
        with pytest.raises(PgError) as err:
            client.query("SELECT arr[1:2] FROM t")
        assert err.value.code == "0A000"
        assert "slices" in err.value.message
    finally:
        client.close()
