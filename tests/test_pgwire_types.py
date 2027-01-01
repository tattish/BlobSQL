"""Type codecs and declared-type OIDs through the PostgreSQL wire frontend.

Covers the first special-type codec (uuid, storage blob16: text and
binary Bind parameters decode to a 16-byte BLOB; results encode back to
canonical text), declared-type-driven RowDescription OIDs (simple
single-table SELECTs report the source column's declared type, with
value inference as the fallback for expressions/joins), and the catalog
reporting of the uuid type.

Known caveat (documented in docs/pgwire-interface.md): uuid values
written as SQL string literals store as TEXT (SQLite applies no
conversion); the read path normalizes them to canonical text, but they
do not compare equal to blob16 values in WHERE clauses. Write uuid
values through bind parameters.
"""

import struct

import pytest

from blobsql.serve import Backend, Server
from blobsql.serve.pgwire import OID_BOOL, PGHandler

from test_pgwire import (OID_BYTEA, OID_FLOAT8, OID_INT8, OID_TEXT,
                         PGClient, PgError, _seed_container, decode_rows)

OID_UUID = 2950

UUID_TEXT = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
UUID_UPPER = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"
UUID_BYTES = bytes.fromhex("a0eebc999c0b4ef8bb6d6bb9bd380a11")


@pytest.fixture()
def typed_served(tmp_path):
    """A seeded container served over pgwire (trust auth)."""
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust")
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    yield c, port
    server.stop()


def _create_docs(client):
    client.query("CREATE TABLE docs (id uuid PRIMARY KEY, title TEXT)")


def test_uuid_ddl_and_catalog(typed_served):
    """uuid DDL passes through; catalog reports typname/atttypid/data_type."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        _create_docs(client)
        _cols, rows, _t = client.query(
            "SELECT data_type FROM information_schema.columns "
            "WHERE table_name = 'docs' AND column_name = 'id'")
        assert decode_rows(_cols, rows) == [["uuid"]]
        _cols, rows, _t = client.query(
            "SELECT typname FROM pg_catalog.pg_type WHERE oid = 2950")
        assert decode_rows(_cols, rows) == [["uuid"]]
        _cols, rows, _t = client.query(
            "SELECT a.atttypid FROM pg_catalog.pg_attribute a "
            "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            "WHERE c.relname = 'docs' AND a.attname = 'id'")
        assert decode_rows(_cols, rows) == [[2950]]
    finally:
        client.close()


def test_uuid_text_param_roundtrip(typed_served):
    """Text-format uuid param (any case) stores as blob16; reads normalize."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        _create_docs(client)
        _c2, _r, tag = client.execute_extended(
            "INSERT INTO docs (id, title) VALUES ($1, $2)",
            params=[UUID_UPPER, "doc1"], param_oids=[OID_UUID, 0])
        assert tag == "INSERT 0 1"
        # storage class is blob (16 bytes), not text
        cols, rows, _t = client.query("SELECT typeof(id) FROM docs")
        assert decode_rows(cols, rows) == [["blob"]]
        # read back: declared OID 2950, canonical lowercase text form
        cols, rows, _t = client.query("SELECT id, title FROM docs")
        assert [oid for _n, oid in cols] == [OID_UUID, OID_TEXT]
        assert rows == [[UUID_TEXT.encode(), b"doc1"]]
        # equality works blob-to-blob through a uuid param
        cols, rows, _t = client.execute_extended(
            "SELECT title FROM docs WHERE id = $1",
            params=[UUID_TEXT], param_oids=[OID_UUID])
        assert decode_rows(cols, rows) == [["doc1"]]
    finally:
        client.close()


def test_uuid_binary_param_roundtrip(typed_served):
    """Binary-format uuid param (16 raw bytes) stores as blob16."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        _create_docs(client)
        _c2, _r, tag = client.execute_extended(
            "INSERT INTO docs (id, title) VALUES ($1, $2)",
            params=[UUID_BYTES, "doc2"], param_oids=[OID_UUID, 0],
            param_fmts=[1, 0])
        assert tag == "INSERT 0 1"
        cols, rows, _t = client.query("SELECT id FROM docs")
        assert [oid for _n, oid in cols] == [OID_UUID]
        assert rows == [[UUID_TEXT.encode()]]
    finally:
        client.close()


def test_uuid_invalid_params_rejected(typed_served):
    """Bad uuid input surfaces as SQLSTATE 22P02 on both formats."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        _create_docs(client)
        with pytest.raises(PgError) as ei:
            client.execute_extended(
                "INSERT INTO docs (id, title) VALUES ($1, 'x')",
                params=["not-a-uuid"], param_oids=[OID_UUID])
        assert ei.value.code == "22P02"
        with pytest.raises(PgError) as ei:
            client.execute_extended(
                "INSERT INTO docs (id, title) VALUES ($1, 'x')",
                params=[b"\x01\x02"], param_oids=[OID_UUID],
                param_fmts=[1])
        assert ei.value.code == "22P02"
    finally:
        client.close()


def test_uuid_empty_result_set_keeps_declared_oid(typed_served):
    """Empty result sets report the declared type, not text."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        _create_docs(client)
        cols, rows, _t = client.query("SELECT id FROM docs WHERE 0")
        assert [oid for _n, oid in cols] == [OID_UUID]
        assert rows == []
        # plain scalar types benefit too (previously all reported text)
        cols, rows, _t = client.query(
            "SELECT id, name, price, data FROM items WHERE 0")
        assert [oid for _n, oid in cols] == [OID_INT8, OID_TEXT,
                                             OID_FLOAT8, OID_BYTEA]
        assert rows == []
    finally:
        client.close()


def test_uuid_null_first_row_keeps_declared_oid(typed_served):
    """A NULL first row no longer forces text inference."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        _create_docs(client)
        client.execute_extended(
            "INSERT INTO docs (id, title) VALUES ($1, $2)",
            params=[None, "nulls"], param_oids=[OID_UUID, 0])
        client.execute_extended(
            "INSERT INTO docs (id, title) VALUES ($1, $2)",
            params=[UUID_TEXT, "real"], param_oids=[OID_UUID, 0])
        cols, rows, _t = client.query(
            "SELECT id FROM docs ORDER BY title DESC")
        assert [oid for _n, oid in cols] == [OID_UUID]
        assert rows == [[UUID_TEXT.encode()], [None]]
    finally:
        client.close()


def test_uuid_literal_insert_normalized_on_read(typed_served):
    """SQL-literal uuid writes store as TEXT (SQLite applies no conversion);
    the read path normalizes them to canonical text with OID 2950. They do
    not compare equal to blob16 values in WHERE - use bind parameters."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        _create_docs(client)
        client.query(
            f"INSERT INTO docs (id, title) VALUES ('{UUID_UPPER}', 'lit')")
        cols, rows, _t = client.query("SELECT typeof(id) FROM docs")
        assert decode_rows(cols, rows) == [["text"]]
        cols, rows, _t = client.query("SELECT id FROM docs")
        assert [oid for _n, oid in cols] == [OID_UUID]
        assert rows == [[UUID_TEXT.encode()]]
    finally:
        client.close()


def test_uuid_alias_qualified_and_expression_shapes(typed_served):
    """Aliases and qualified refs resolve; expressions fall back to
    value inference."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        _create_docs(client)
        client.execute_extended(
            "INSERT INTO docs (id, title) VALUES ($1, $2)",
            params=[UUID_TEXT, "doc1"], param_oids=[OID_UUID, 0])
        cols, _r, _t = client.query("SELECT id AS uid FROM docs")
        assert [oid for _n, oid in cols] == [OID_UUID]
        cols, _r, _t = client.query("SELECT docs.id FROM docs")
        assert [oid for _n, oid in cols] == [OID_UUID]
        cols, _r, _t = client.query("SELECT upper(title) FROM docs")
        assert [oid for _n, oid in cols] == [OID_TEXT]  # expression fallback
        # extended protocol (Describe portal) uses the same resolution
        cols, rows, _t = client.execute_extended(
            "SELECT id FROM docs WHERE title = $1", params=["doc1"])
        assert [oid for _n, oid in cols] == [OID_UUID]
        assert rows == [[UUID_TEXT.encode()]]
    finally:
        client.close()


def test_bool_column_wire_encoding(typed_served):
    """BOOLEAN columns report OID 16 and encode as PG t/f text (SQLite
    stores 0/1); text and binary COPY follow the same encoding."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE flags (id INTEGER PRIMARY KEY, "
                     "active BOOLEAN)")
        client.execute_extended(
            "INSERT INTO flags (id, active) VALUES ($1, $2)",
            params=["1", "t"], param_oids=[0, OID_BOOL])
        client.execute_extended(
            "INSERT INTO flags (id, active) VALUES ($1, $2)",
            params=["2", "f"], param_oids=[0, OID_BOOL])
        cols, rows, _t = client.query("SELECT active FROM flags ORDER BY id")
        assert [oid for _n, oid in cols] == [OID_BOOL]
        assert rows == [[b"t"], [b"f"]]
        # empty result set keeps the declared (wire-safe) OID
        cols, rows, _t = client.query("SELECT active FROM flags WHERE 0")
        assert [oid for _n, oid in cols] == [OID_BOOL]
        assert rows == []
        # text COPY emits t/f
        fmt, _ncols, data, _tag = client.copy_to(
            "COPY (SELECT active FROM flags ORDER BY id) TO STDOUT")
        assert fmt == 0
        assert data == b"t\nf\n"
        # binary COPY emits one byte per value
        fmt, _ncols, data, _tag = client.copy_to(
            'COPY (SELECT active FROM flags ORDER BY id) TO STDOUT '
            '(FORMAT "binary")')
        assert fmt == 1
        assert b"\x00\x01\x00\x00\x00\x01\x01" in data  # nfields, len, t
        assert b"\x00\x01\x00\x00\x00\x01\x00" in data  # nfields, len, f
    finally:
        client.close()


def test_timestamp_decl_uses_codec(typed_served):
    """timestamp declarations are wire-safe since their codec landed:
    the declared OID 1114 is emitted and values encode through the
    codec (lenient TEXT storage normalizes on the way out). date still
    falls back to value inference (no codec yet)."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE events (id INTEGER PRIMARY KEY, "
                     "happened TIMESTAMP, on_date DATE)")
        client.query("INSERT INTO events (happened, on_date) VALUES "
                     "('2026-01-15 10:30:00', '2026-01-15')")
        cols, rows, _t = client.query("SELECT happened FROM events")
        assert [oid for _n, oid in cols] == [1114]
        assert rows == [[b"2026-01-15 10:30:00"]]
        cols, rows, _t = client.query("SELECT happened FROM events WHERE 0")
        assert [oid for _n, oid in cols] == [1114]
        assert rows == []
        # date still falls back to value inference
        cols, rows, _t = client.query("SELECT on_date FROM events")
        assert [oid for _n, oid in cols] == [OID_TEXT]
        # the catalog still reports the declared types
        cols, rows, _t = client.query(
            "SELECT data_type FROM information_schema.columns "
            "WHERE table_name = 'events' AND column_name = 'happened'")
        assert decode_rows(cols, rows) == [["timestamp without time zone"]]
    finally:
        client.close()


def test_schema_qualified_declared_oids(typed_served):
    """Schema-qualified tables (attached catalog DBs) resolve declared
    types too; empty results keep them."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        _create_docs(client)
        cols, rows, _t = client.query(
            "SELECT oid, typname FROM pg_catalog.pg_type WHERE 0")
        assert [oid for _n, oid in cols] == [OID_INT8, OID_TEXT]
        assert rows == []
    finally:
        client.close()


def test_uuid_copy_to_binary(typed_served):
    """COPY TO STDOUT binary encodes uuid columns as 16 raw bytes."""
    _c, port = typed_served
    client = PGClient(port)
    try:
        _create_docs(client)
        client.execute_extended(
            "INSERT INTO docs (id, title) VALUES ($1, $2)",
            params=[UUID_TEXT, "doc1"], param_oids=[OID_UUID, 0])
        fmt, ncols, data, tag = client.copy_to(
            'COPY (SELECT id FROM docs) TO STDOUT (FORMAT "binary")')
        assert fmt == 1 and ncols == 1
        assert data.startswith(b"PGCOPY\n\xff\r\n\x00")
        off = 19  # signature + flags + ext length
        (nfields,) = struct.unpack("!h", data[off:off + 2])
        assert nfields == 1
        (length,) = struct.unpack("!i", data[off + 2:off + 6])
        assert length == 16
        assert data[off + 6:off + 6 + 16] == UUID_BYTES
    finally:
        client.close()
