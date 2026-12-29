"""json / jsonb scalar types through the PostgreSQL wire frontend (phase 4).

Covers the json/jsonb codecs (serve/codecs.py): DDL with json/jsonb
declared types maps to OIDs 114/3802 in the catalog, Bind parameters
validate JSON text (22P02 on invalid), jsonb binary format is a version
byte (1) + UTF-8 JSON text (22P03 on a bad version byte), json has no
binary format (0A000, as in PostgreSQL), and results encode back as the
stored JSON text.

Storage is the JSON text as given (validated on the param path); PG's
jsonb normalization (key order, whitespace, duplicate keys) is NOT
implemented - documented gap. SQL-literal writes bypass validation
(lenient read path, uuid-codec precedent).

SQL surface: SQLite's -> / ->> operators pass through unchanged (their
semantics match PG jsonb for label shorthand, full paths, chaining and
0-based indexes - verified); @> dispatches to jsonb containment when
both operands are JSON objects (dict+dict) and keeps multiset array
semantics for list+list; jsonb_contains(a, b) is the function form.
#> / #>> and json[] / jsonb[] arrays are deferred.
"""

import json
import struct

import pytest

from blobsql.serve import (Backend, InvalidBinaryRepresentation,
                           InvalidTextRepresentation, Server,
                           UnsupportedStatement)
from blobsql.serve.arraysql import _arr_json_impl, _jsonb_contains
from blobsql.serve.codecs import (OID_JSON, OID_JSONB, SPECIAL_CODECS,
                                 parse_json_text)
from blobsql.serve.pgwire import PGHandler

from test_pgwire import PGClient, PgError, _seed_container

OID_INT8 = 20
OID_TEXT = 25


@pytest.fixture()
def js_served(tmp_path):
    """A seeded container served over pgwire (trust auth)."""
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust")
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    yield c, port
    server.stop()


def _bin_copy_payload(rows):
    """Spec-level binary COPY payload; values are pre-encoded bytes/None."""
    out = [b"PGCOPY\n\xff\r\n\x00", struct.pack("!II", 0, 0)]
    for row in rows:
        out.append(struct.pack("!h", len(row)))
        for v in row:
            if v is None:
                out.append(struct.pack("!i", -1))
            else:
                out.append(struct.pack("!i", len(v)) + v)
    out.append(struct.pack("!h", -1))
    return b"".join(out)


# -- unit: codecs -------------------------------------------------------------

def test_json_codec_text_roundtrip():
    codec = SPECIAL_CODECS[OID_JSON]
    assert codec.decode_param(b'{"a":1}', 0) == '{"a":1}'
    assert codec.decode_param(b'[1,2]', 0) == '[1,2]'
    assert codec.encode_text('{"a":1}') == b'{"a":1}'
    assert codec.encode_text({"a": 1}) == b'{"a":1}'
    assert codec.encode_text(b'{"a":1}') == b'{"a":1}'


def test_jsonb_binary_version_byte_roundtrip():
    codec = SPECIAL_CODECS[OID_JSONB]
    assert codec.decode_param(b'\x01{"a":1}', 1) == '{"a":1}'
    assert codec.encode_binary('{"a":1}') == b'\x01{"a":1}'
    # roundtrip
    assert codec.decode_param(codec.encode_binary('{"a":[1,2]}'), 1) \
        == '{"a":[1,2]}'


def test_json_invalid_text_rejected():
    for oid in (OID_JSON, OID_JSONB):
        with pytest.raises(InvalidTextRepresentation):
            SPECIAL_CODECS[oid].decode_param(b'not json', 0)
    with pytest.raises(InvalidTextRepresentation):
        parse_json_text('{"a":}')


def test_json_binary_refused():
    """json (OID 114) has no binary format in PostgreSQL either."""
    codec = SPECIAL_CODECS[OID_JSON]
    with pytest.raises(UnsupportedStatement):
        codec.decode_param(b'\x01{}', 1)
    with pytest.raises(UnsupportedStatement):
        codec.encode_binary('{}')


def test_jsonb_binary_bad_version_byte():
    codec = SPECIAL_CODECS[OID_JSONB]
    with pytest.raises(InvalidBinaryRepresentation):
        codec.decode_param(b'\x02{"a":1}', 1)
    with pytest.raises(InvalidBinaryRepresentation):
        codec.decode_param(b'', 1)
    with pytest.raises(InvalidTextRepresentation):
        codec.decode_param(b'\x01not json', 1)


# -- unit: jsonb containment ---------------------------------------------------

@pytest.mark.parametrize("a,b,expected", [
    ({"a": 1, "b": 2}, {"a": 1}, True),           # key subset
    ({"a": 1}, {"b": 2}, False),                  # missing key
    ({"a": {"b": {"c": 1}, "d": 2}}, {"a": {"b": {"c": 1}}}, True),
    ({"a": {"b": 1}}, {"a": {"b": 2}}, False),
    ([1, 2, 2], [2, 2], True),                    # dup-insensitive
    ([{"a": 1}, {"b": 2}], [{"a": 1}], True),
    ([1, 2], [3], False),
    ({"a": [1, {"b": 2}]}, {"a": [{"b": 2}]}, True),
    (1, 1, True),
    (1, 2, False),
    (None, None, True),                           # JSON null
    ({"a": None}, {"a": None}, True),
    ({"a": 1}, [1], False),                       # dict vs list
    ({"a": True}, {"a": 1}, False),                # bool != int
    ('{"a":1}', '{"a":1}', True),                 # strings compare as scalars
])
def test_jsonb_contains(a, b, expected):
    assert _jsonb_contains(a, b) is expected


def test_arr_json_object_passthrough():
    """JSON objects pass through arr_json (array literal parse fails,
    JSON parse succeeds); array literals still parse as arrays."""
    assert _arr_json_impl('{"a":1}') == '{"a":1}'
    assert _arr_json_impl('{"a":{"b":[1,2]}}') == '{"a":{"b":[1,2]}}'
    assert _arr_json_impl('{1,2,3}') == '[1,2,3]'
    assert _arr_json_impl('{}') == '[]'  # empty braces = empty array
    with pytest.raises(InvalidTextRepresentation):
        _arr_json_impl('{"a":}')


# -- wire: DDL and catalog -----------------------------------------------------

def test_json_ddl_and_catalog(js_served):
    _c, port = js_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE js (id INTEGER PRIMARY KEY, "
                     "doc jsonb, raw json)")
        _cols, rows, _t = client.query(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_name = 'js' ORDER BY ordinal_position")
        assert [r[1].decode() for r in rows] == ["bigint", "jsonb", "json"]
        _cols, rows, _t = client.query(
            "SELECT atttypid FROM pg_catalog.pg_attribute "
            "WHERE attname = 'doc'")
        assert rows[0][0] == str(OID_JSONB).encode()
        _cols, rows, _t = client.query(
            "SELECT atttypid FROM pg_catalog.pg_attribute "
            "WHERE attname = 'raw'")
        assert rows[0][0] == str(OID_JSON).encode()
        _cols, rows, _t = client.query(
            "SELECT typname FROM pg_catalog.pg_type WHERE oid = 3802")
        assert rows[0][0] == b"jsonb"
        _cols, rows, _t = client.query(
            "SELECT typname FROM pg_catalog.pg_type WHERE oid = 114")
        assert rows[0][0] == b"json"
    finally:
        client.close()


# -- wire: parameter and result roundtrips -------------------------------------

def test_json_param_roundtrip(js_served):
    """Text Bind params with json/jsonb OIDs validate and store as given;
    results come back with the declared OID and the raw JSON text."""
    _c, port = js_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE js2 (id INTEGER PRIMARY KEY, "
                     "doc jsonb, raw json)")
        client.execute_extended(
            "INSERT INTO js2 (id, doc, raw) VALUES ($1, $2, $3)",
            [b"1", b'{"a":1,"b":[1,2]}', b'{"x": true}'],
            param_oids=[OID_INT8, OID_JSONB, OID_JSON])
        columns, rows, _tag = client.query(
            "SELECT doc, raw FROM js2 WHERE id = 1")
        assert [oid for _name, oid in columns] == [OID_JSONB, OID_JSON]
        assert rows == [[b'{"a":1,"b":[1,2]}', b'{"x": true}']]
    finally:
        client.close()


def test_json_invalid_param_rejected(js_served):
    _c, port = js_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE js3 (id INTEGER PRIMARY KEY, doc jsonb)")
        with pytest.raises(PgError) as err:
            client.execute_extended(
                "INSERT INTO js3 (id, doc) VALUES ($1, $2)",
                [b"1", b'not json'],
                param_oids=[OID_INT8, OID_JSONB])
        assert err.value.code == "22P02"
    finally:
        client.close()


def test_jsonb_binary_param_roundtrip(js_served):
    """Binary Bind param: version byte 1 + UTF-8 JSON text."""
    _c, port = js_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE js4 (id INTEGER PRIMARY KEY, doc jsonb)")
        client.execute_extended(
            "INSERT INTO js4 (id, doc) VALUES ($1, $2)",
            [b"1", b'\x01{"a":1}'],
            param_oids=[OID_INT8, OID_JSONB],
            param_fmts=[0, 1])
        columns, rows, _tag = client.query("SELECT doc FROM js4")
        assert [oid for _n, oid in columns] == [OID_JSONB]
        assert rows == [[b'{"a":1}']]
        # bad version byte -> 22P03
        with pytest.raises(PgError) as err:
            client.execute_extended(
                "INSERT INTO js4 (id, doc) VALUES ($1, $2)",
                [b"2", b'\x02{"a":1}'],
                param_oids=[OID_INT8, OID_JSONB],
                param_fmts=[0, 1])
        assert err.value.code == "22P03"
        # json (114) binary param -> 0A000
        client.query("CREATE TABLE js5 (id INTEGER PRIMARY KEY, raw json)")
        with pytest.raises(PgError) as err:
            client.execute_extended(
                "INSERT INTO js5 (id, raw) VALUES ($1, $2)",
                [b"1", b'\x01{}'],
                param_oids=[OID_INT8, OID_JSON],
                param_fmts=[0, 1])
        assert err.value.code == "0A000"
    finally:
        client.close()


def test_json_sql_literal_lenient_read(js_served):
    """SQL string literal writes bypass validation (lenient path)."""
    _c, port = js_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE js6 (id INTEGER PRIMARY KEY, doc jsonb)")
        client.query("INSERT INTO js6 (id, doc) VALUES (1, '{\"a\":1}')")
        columns, rows, _tag = client.query("SELECT doc FROM js6")
        assert [oid for _n, oid in columns] == [OID_JSONB]
        assert rows == [[b'{"a":1}']]
    finally:
        client.close()


# -- wire: SQL surface ----------------------------------------------------------

def test_json_arrow_operators_passthrough(js_served):
    """SQLite -> / ->> match PG jsonb semantics for label shorthand,
    chaining and integer indexes; they pass through the rewrite unchanged.
    Result OIDs fall back to value inference (documented gap)."""
    _c, port = js_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE js7 (id INTEGER PRIMARY KEY, doc jsonb)")
        client.execute_extended(
            "INSERT INTO js7 (id, doc) VALUES ($1, $2)",
            [b"1", b'{"a":{"b":[10,20]},"c":null}'],
            param_oids=[OID_INT8, OID_JSONB])
        _cols, rows, _t = client.query(
            "SELECT doc->'a'->>'b' FROM js7 WHERE id = 1")
        # ->> on an array returns the array as JSON text in SQLite
        assert rows[0][0] is not None
        _cols, rows, _t = client.query(
            "SELECT doc->'a'->'b'->>0 FROM js7 WHERE id = 1")
        assert rows == [[b"10"]]
        _cols, rows, _t = client.query(
            "SELECT doc->>'missing' FROM js7 WHERE id = 1")
        assert rows == [[None]]
    finally:
        client.close()


def test_jsonb_contains_operator_wire(js_served):
    """@> with a JSON object literal dispatches to jsonb containment."""
    _c, port = js_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE js8 (id INTEGER PRIMARY KEY, doc jsonb)")
        client.execute_extended(
            "INSERT INTO js8 (id, doc) VALUES ($1, $2)",
            [b"1", b'{"a":1,"b":{"c":2},"d":[1,2,3]}'],
            param_oids=[OID_INT8, OID_JSONB])
        client.execute_extended(
            "INSERT INTO js8 (id, doc) VALUES ($1, $2)",
            [b"2", b'{"a":9}'],
            param_oids=[OID_INT8, OID_JSONB])
        _cols, rows, _t = client.query(
            "SELECT id FROM js8 WHERE doc @> '{\"a\":1}' ORDER BY id")
        assert [r[0] for r in rows] == [b"1"]
        _cols, rows, _t = client.query(
            "SELECT id FROM js8 WHERE doc @> '{\"b\":{\"c\":2}}'")
        assert [r[0] for r in rows] == [b"1"]
        _cols, rows, _t = client.query(
            "SELECT id FROM js8 WHERE doc @> '{\"d\":[2,2]}'")
        assert [r[0] for r in rows] == [b"1"]  # dup-insensitive
        _cols, rows, _t = client.query(
            "SELECT id FROM js8 WHERE doc @> '{\"a\":9,\"b\":1}'")
        assert rows == []
        # function form
        _cols, rows, _t = client.query(
            "SELECT id FROM js8 WHERE jsonb_contains(doc, '{\"a\":1}')")
        assert [r[0] for r in rows] == [b"1"]
        # array semantics preserved: text[] column still multiset
        client.query("CREATE TABLE js9 (id INTEGER PRIMARY KEY, tags text[])")
        client.execute_extended(
            "INSERT INTO js9 (id, tags) VALUES ($1, $2)",
            [b"1", b"{a,b,b}"], param_oids=[OID_INT8, 1009])
        _cols, rows, _t = client.query(
            "SELECT id FROM js9 WHERE tags @> '{b,b}'")
        assert [r[0] for r in rows] == [b"1"]
        _cols, rows, _t = client.query(
            "SELECT id FROM js9 WHERE tags @> '{b,b,b}'")
        assert rows == []
    finally:
        client.close()


# -- wire: COPY ------------------------------------------------------------------

def test_json_text_copy(js_served):
    _c, port = js_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE js10 (id INTEGER PRIMARY KEY, doc jsonb)")
        _c2, _r2, tag = client.copy_simple(
            "COPY js10 (id, doc) FROM STDIN",
            b'1\t{"a":1}\n2\t[1,2]\n')
        assert tag == "COPY 2"
        _cols, rows, _t = client.query("SELECT doc FROM js10 ORDER BY id")
        assert rows == [[b'{"a":1}'], [b'[1,2]']]
    finally:
        client.close()


def test_jsonb_binary_copy_roundtrip(js_served):
    """COPY TO binary with a jsonb column (version byte + text) feeds
    back into COPY FROM binary."""
    _c, port = js_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE js11 (id INTEGER PRIMARY KEY, doc jsonb)")
        client.execute_extended(
            "INSERT INTO js11 (id, doc) VALUES ($1, $2)",
            [b"1", b'{"a":1}'], param_oids=[OID_INT8, OID_JSONB])
        client.execute_extended(
            "INSERT INTO js11 (id, doc) VALUES ($1, $2)",
            [b"2", None], param_oids=[OID_INT8, OID_JSONB])
        fmt, ncols, data, tag = client.copy_to(
            "COPY (SELECT id, doc FROM js11 ORDER BY id) "
            "TO STDOUT (FORMAT BINARY)")
        assert fmt == 1 and ncols == 2 and tag == "COPY 2"
        # spot-check the jsonb binary field: version byte 1 + JSON text
        assert b'\x01{"a":1}' in data
        client.query("CREATE TABLE js12 (id INTEGER PRIMARY KEY, doc jsonb)")
        _c2, _r2, tag2 = client.copy_simple(
            "COPY js12 (id, doc) FROM STDIN (FORMAT BINARY)", data)
        assert tag2 == "COPY 2"
        _cols, rows, _t = client.query("SELECT doc FROM js12 ORDER BY id")
        assert rows == [[b'{"a":1}'], [None]]
    finally:
        client.close()


def test_json_binary_copy_from_refused(js_served):
    """Binary COPY FROM into a json (114) column is refused (0A000):
    json has no binary format."""
    _c, port = js_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE js13 (id INTEGER PRIMARY KEY, raw json)")
        payload = _bin_copy_payload([(struct.pack("!q", 1), b'\x01{}')])
        with pytest.raises(PgError) as err:
            client.copy_simple(
                "COPY js13 (id, raw) FROM STDIN (FORMAT BINARY)", payload)
        assert err.value.code == "0A000"
    finally:
        client.close()
