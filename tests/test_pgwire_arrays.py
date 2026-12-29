"""Array types through the PostgreSQL wire frontend (text format, phase 1).

Covers the array codecs (serve/arrays.py): array DDL passes through to
SQLite (which preserves the declared type verbatim), Bind parameters
with array OIDs decode from PostgreSQL array literals to JSON storage
text, results encode back to canonical literals with the declared
array OID, the catalog reports ARRAY data_type / array atttypid /
"_"-prefixed pg_type typnames, and malformed literals are rejected
with 22P02. Binary array format is phase 2 and refused with 0A000.

Lenient read path (uuid-codec precedent): values written as SQL string
literals store as the raw PG literal, not JSON; the read path
normalizes them to the canonical literal on the way out.
"""

import pytest

from blobsql.serve import Backend, InvalidTextRepresentation, Server
from blobsql.serve.arrays import (array_to_json, format_array_literal,
                                   parse_array_literal)
from blobsql.serve.pgwire import PGHandler

from test_pgwire import PGClient, PgError, _seed_container

# array OIDs (PostgreSQL conventions)
OID_BOOL_ARR = 1000
OID_BYTEA_ARR = 1001
OID_INT2_ARR = 1005
OID_INT4_ARR = 1007
OID_TEXT_ARR = 1009
OID_VARCHAR_ARR = 1015
OID_INT8_ARR = 1016
OID_FLOAT4_ARR = 1021
OID_FLOAT8_ARR = 1022
OID_UUID_ARR = 2951

OID_INT8 = 20
OID_TEXT = 25
OID_BOOL = 16
OID_FLOAT8 = 701
OID_UUID = 2950
OID_BYTEA = 17


@pytest.fixture()
def arr_served(tmp_path):
    """A seeded container served over pgwire (trust auth)."""
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust")
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    yield c, port
    server.stop()


# -- unit: literal parser / encoder ----------------------------------------

@pytest.mark.parametrize("elem_oid,literal,expected", [
    (OID_INT8, "{1,2,3}", [1, 2, 3]),
    (OID_INT8, "{}", []),
    (OID_INT8, "{NULL,1}", [None, 1]),
    (OID_INT8, "{{1,2},{3,4}}", [[1, 2], [3, 4]]),
    (OID_INT8, "[0:2]={1,2,3}", [1, 2, 3]),  # bounds prefix ignored
    (OID_INT8, "{ 1 , 2 }", [1, 2]),
    (OID_TEXT, '{"a,b","c\\"d",""}', ["a,b", 'c"d', ""]),
    (OID_TEXT, "{apple,NULL}", ["apple", None]),
    (OID_TEXT, '{"NULL"}', ["NULL"]),  # quoted NULL is a string
    (OID_BOOL, "{t,f,NULL}", [True, False, None]),
    (OID_BOOL, "{true,false,1,0}", [True, False, True, False]),
    (OID_FLOAT8, "{1.5,-2.25}", [1.5, -2.25]),
    (OID_UUID, "{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}",
     ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"]),  # canonicalized
    (OID_BYTEA, '{"\\\\x01ff"}', ["\\x01ff"]),
])
def test_parse_array_literal(elem_oid, literal, expected):
    assert parse_array_literal(literal, elem_oid) == expected


@pytest.mark.parametrize("literal", [
    "{1,2", "{1,x}", '{"a', "{1 2}", "[0:2={1,2}", "null", "{1,}", "{}x",
    "", "{1.5}",  # 1.5 is not a bigint
])
def test_parse_array_literal_malformed(literal):
    with pytest.raises(InvalidTextRepresentation):
        parse_array_literal(literal, OID_INT8)


def test_array_json_storage_roundtrip():
    """literal -> JSON storage -> canonical literal, per element type."""
    cases = [
        (OID_INT8, "{1,2,3}", "{1,2,3}"),
        (OID_INT8, "{}", "{}"),
        (OID_INT8, "{NULL,1}", "{NULL,1}"),
        (OID_INT8, "{{1,2},{3,4}}", "{{1,2},{3,4}}"),
        (OID_TEXT, '{"a,b","c\\"d",""}', '{"a,b","c\\"d",""}'),
        (OID_TEXT, '{"NULL"}', '{"NULL"}'),
        (OID_BOOL, "{t,f,NULL}", "{t,f,NULL}"),
        (OID_FLOAT8, "{1.5,-2.25}", "{1.5,-2.25}"),
        (OID_UUID, "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
         "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}"),
        (OID_BYTEA, '{"\\\\x01ff"}', '{"\\\\x01ff"}'),
    ]
    for elem_oid, literal, expected in cases:
        js = array_to_json(literal, elem_oid)
        assert format_array_literal(js, elem_oid) == expected
        # lenient: the raw literal also formats back canonically
        assert format_array_literal(literal, elem_oid) == expected


def test_format_array_literal_from_json_storage():
    assert format_array_literal("[1,2,3]", OID_INT8) == "{1,2,3}"
    assert format_array_literal('["a,b"]', OID_TEXT) == '{"a,b"}'
    assert format_array_literal("[true,false,null]", OID_BOOL) == "{t,f,NULL}"
    assert format_array_literal("[]", OID_INT8) == "{}"
    assert format_array_literal("[[1,2],[3,4]]", OID_INT8) == "{{1,2},{3,4}}"


# -- wire: DDL and catalog ---------------------------------------------------

def test_array_ddl_and_catalog(arr_served):
    _c, port = arr_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE arr (id INTEGER PRIMARY KEY, "
                     "tags text[], scores float8[], flags bool[])")
        _cols, rows, _t = client.query(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_name = 'arr' ORDER BY ordinal_position")
        assert [r[1].decode() for r in rows] == ["bigint", "ARRAY", "ARRAY",
                                                 "ARRAY"]
        _cols, rows, _t = client.query(
            "SELECT atttypid FROM pg_catalog.pg_attribute "
            "WHERE attname = 'tags'")
        assert rows[0][0] == str(OID_TEXT_ARR).encode()
        _cols, rows, _t = client.query(
            "SELECT typname FROM pg_catalog.pg_type WHERE oid = 1009")
        assert rows[0][0] == b"_text"
    finally:
        client.close()


# -- wire: parameter and result roundtrips -----------------------------------

def test_array_param_roundtrip(arr_served):
    """Bind params with array OIDs (text format) decode to JSON storage;
    results encode back to canonical literals with the array OID."""
    _c, port = arr_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE arr2 (id INTEGER PRIMARY KEY, "
                     "nums int8[], words text[], flags bool[])")
        client.execute_extended(
            "INSERT INTO arr2 (id, nums, words, flags) "
            "VALUES ($1, $2, $3, $4)",
            [b"1", b"{1,2,3}", b'{"a,b","c"}', b"{t,f,NULL}"],
            param_oids=[OID_INT8, OID_INT8_ARR, OID_TEXT_ARR, OID_BOOL_ARR])
        columns, rows, _tag = client.query(
            "SELECT nums, words, flags FROM arr2 WHERE id = 1")
        oids = [oid for _name, oid in columns]
        assert oids == [OID_INT8_ARR, OID_TEXT_ARR, OID_BOOL_ARR]
        # canonical output quotes minimally, as PostgreSQL does
        assert rows == [[b"{1,2,3}", b'{"a,b",c}', b"{t,f,NULL}"]]
    finally:
        client.close()


def test_array_sql_literal_lenient_read(arr_served):
    """SQL string literals store raw; the read path normalizes them."""
    _c, port = arr_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE arr3 (id INTEGER PRIMARY KEY, nums int8[])")
        client.query("INSERT INTO arr3 VALUES (1, '{3,1,2}')")
        client.query("INSERT INTO arr3 VALUES (2, '{}')")
        client.query("INSERT INTO arr3 VALUES (3, NULL)")
        columns, rows, _tag = client.query(
            "SELECT nums FROM arr3 ORDER BY id")
        assert [oid for _n, oid in columns] == [OID_INT8_ARR]
        assert rows == [[b"{3,1,2}"], [b"{}"], [None]]
    finally:
        client.close()


def test_array_multidim_and_uuid(arr_served):
    _c, port = arr_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE arr4 (id INTEGER PRIMARY KEY, "
                     "grid int8[][], uid uuid[])")
        client.execute_extended(
            "INSERT INTO arr4 (id, grid, uid) VALUES ($1, $2, $3)",
            [b"1", b"{{1,2},{3,4}}",
             b"{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}"],
            param_oids=[OID_INT8, OID_INT8_ARR, OID_UUID_ARR])
        columns, rows, _tag = client.query("SELECT grid, uid FROM arr4")
        assert [oid for _n, oid in columns] == [OID_INT8_ARR, OID_UUID_ARR]
        assert rows == [[b"{{1,2},{3,4}}",
                         b"{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}"]]
    finally:
        client.close()


def test_array_malformed_literal_rejected(arr_served):
    _c, port = arr_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE arr5 (id INTEGER PRIMARY KEY, nums int8[])")
        with pytest.raises(PgError) as err:
            client.execute_extended(
                "INSERT INTO arr5 (id, nums) VALUES ($1, $2)",
                [b"1", b"{1,x}"], param_oids=[OID_INT8, OID_INT8_ARR])
        assert err.value.code == "22P02"
        assert "invalid input syntax" in err.value.message
        with pytest.raises(PgError) as err2:
            client.execute_extended(
                "INSERT INTO arr5 (id, nums) VALUES ($1, $2)",
                [b"2", b"{1,2"], param_oids=[OID_INT8, OID_INT8_ARR])
        assert err2.value.code == "22P02"
        assert "malformed array literal" in err2.value.message
    finally:
        client.close()


def test_array_binary_param_refused(arr_served):
    """Binary array format is phase 2; refused cleanly with 0A000."""
    _c, port = arr_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE arr6 (id INTEGER PRIMARY KEY, nums int8[])")
        with pytest.raises(PgError) as err:
            client.execute_extended(
                "INSERT INTO arr6 (id, nums) VALUES ($1, $2)",
                [b"1", b"\x00\x00\x00\x01\x00\x00\x00\x14"
                       b"\x00\x00\x00\x01\x00\x00\x00\x01"
                       b"\x00\x00\x00\x08\x00\x00\x00\x00\x00\x00\x00\x01"],
                param_oids=[OID_INT8, OID_INT8_ARR],
                param_fmts=[0, 1])
        assert err.value.code == "0A000"
        assert "binary array" in err.value.message
    finally:
        client.close()
