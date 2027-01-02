"""pgwire JDBC-compatibility slice (Unity Catalog phase 1) - tests.

Covers the small parsing fixes and the timestamp codec that the
Unity Catalog OSS evaluation verified as gaps through real pgjdbc
(docs/unity-catalog-pgwire.md):

- multi-word GUC parsing (SHOW TRANSACTION ISOLATION LEVEL and
  friends; benign SET/RESET no-ops; SET SESSION CHARACTERISTICS)
- ALTER TABLE ... ALTER COLUMN ... TYPE emulated by a table rebuild
  (serve/altersql.py; declared type updated, rows and indexes kept)
- ILIKE rewritten to lower() LIKE lower()
- FOR UPDATE / FOR SHARE locking clauses stripped
- timestamp/timestamptz codec (int64 µs since Unix epoch storage,
  PostgreSQL binary wire form, lenient TEXT reads)

Wire tests use the raw-socket PGClient helper; a dev-only pgjdbc
integration run in WSL re-verifies the driver-level scenarios.
"""

import struct

import pytest

from blobsql.serve import InvalidTextRepresentation
from blobsql.serve.codecs import (TIMESTAMP_CODEC, TIMESTAMPTZ_CODEC,
                                  format_timestamp_us, parse_timestamp_us)
from blobsql.serve.__init__ import rewrite_sql

from test_pgwire import (OID_FLOAT8, OID_INT8, OID_TEXT, PGClient, PgError,
                         _binary_copy_payload, decode_rows,
                         served)  # noqa: F401 (fixture)

OID_INT4 = 23
OID_TIMESTAMP = 1114
OID_TIMESTAMPTZ = 1184


# -- unit: timestamp codec -----------------------------------------------------

def test_timestamp_parse_format_roundtrip():
    us = parse_timestamp_us("2027-01-01 20:42:13.069")
    assert format_timestamp_us(us, with_tz=False) == "2027-01-01 20:42:13.069"
    assert format_timestamp_us(us, with_tz=True) == \
        "2027-01-01 20:42:13.069+00"
    # ISO shapes and offsets normalize to the same instant
    assert parse_timestamp_us("2027-01-01T20:42:13.069+00") == us
    assert parse_timestamp_us("2027-01-01 20:42:13.069Z") == us
    assert parse_timestamp_us("2027-01-01 20:42:13.069+00:00") == us
    assert parse_timestamp_us("2027-01-01 15:12:13.069-05:30") == us
    assert parse_timestamp_us("2027-01-01 15:12:13.069-0530") == us
    # date-only is midnight; whole seconds carry no fraction
    assert parse_timestamp_us("2027-01-01") == \
        parse_timestamp_us("2027-01-01 00:00:00")
    assert format_timestamp_us(parse_timestamp_us("2027-01-01 00:00:00"),
                               with_tz=False) == "2027-01-01 00:00:00"


def test_timestamp_binary_wire_form():
    """PostgreSQL binary: int64 µs since 2000-01-01, big-endian."""
    us = parse_timestamp_us("2027-01-01 20:42:13.069")
    pg_us = us + 946684800000000
    raw = struct.pack("!q", pg_us)
    assert TIMESTAMP_CODEC.decode_param(raw, 1) == us
    assert TIMESTAMP_CODEC.encode_binary(us) == raw
    assert TIMESTAMPTZ_CODEC.decode_param(raw, 1) == us
    with pytest.raises(Exception):
        TIMESTAMP_CODEC.decode_param(b"\x00\x01", 1)


def test_timestamp_lenient_and_errors():
    # TEXT storage (SQL literal writes) normalizes on the way out
    assert TIMESTAMP_CODEC.encode_text("2027-01-01 20:42:13.069") == \
        b"2027-01-01 20:42:13.069"
    assert TIMESTAMPTZ_CODEC.encode_text("2027-01-01 20:42:13.069+00") == \
        b"2027-01-01 20:42:13.069+00"
    # int passes through as storage form
    assert parse_timestamp_us(1798836133069000) == 1798836133069000
    with pytest.raises(InvalidTextRepresentation):
        parse_timestamp_us("not a timestamp")
    with pytest.raises(InvalidTextRepresentation):
        parse_timestamp_us("2027-13-01 00:00:00")


# -- unit: SQL rewrites ----------------------------------------------------------

def test_rewrite_ilike():
    assert rewrite_sql("select * from t where name ilike 'alice'") == \
        "select * from t where lower(name) LIKE lower('alice')"
    assert rewrite_sql("select * from t where name ilike ?") == \
        "select * from t where lower(name) LIKE lower(?)"
    assert rewrite_sql("select * from t where a.b ILIKE \"C D\"") == \
        'select * from t where lower(a.b) LIKE lower("C D")'


def test_rewrite_for_update_stripped():
    assert rewrite_sql("select id from t for update") == "select id from t"
    assert rewrite_sql("select id from t for update nowait") == \
        "select id from t"
    assert rewrite_sql("select id from t for share") == "select id from t"
    assert rewrite_sql("select id from t for no key update") == \
        "select id from t"
    # unrelated statements untouched
    assert rewrite_sql("select * from t where x = 4") == \
        "select * from t where x = 4"


# -- wire: GUC parsing ------------------------------------------------------------

def test_show_multiword_gucs(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        cols, rows, _tag = client.query("SHOW TRANSACTION ISOLATION LEVEL")
        assert decode_rows(cols, rows) == [["read committed"]]
        cols, rows, _tag = client.query("SHOW timezone")
        assert decode_rows(cols, rows) == [["UTC"]]
        cols, rows, _tag = client.query("SHOW server_version")
        assert decode_rows(cols, rows) == [["16.0"]]
        cols, rows, _tag = client.query("SHOW search_path")
        assert decode_rows(cols, rows) == [["public"]]
        # unknown multi-word name: refused with the full name
        with pytest.raises(PgError) as err:
            client.query("SHOW some unknown guc")
        assert "some unknown guc" in str(err.value)
        # synchronous_commit still works
        cols, rows, _tag = client.query("SHOW synchronous_commit")
        assert decode_rows(cols, rows) == [["on"]]
    finally:
        client.close()


def test_show_guc_extended_protocol(served):
    """pgjdbc sends SHOW through the extended protocol."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        cols, rows, _tag = client.execute_extended(
            "SHOW TRANSACTION ISOLATION LEVEL")
        assert decode_rows(cols, rows) == [["read committed"]]
    finally:
        client.close()


def test_set_benign_gucs_and_tx_characteristics(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        _c2, _r, tag = client.query("SET application_name = 'uc'")
        assert tag == "SET"
        _c2, _r, tag = client.query("SET extra_float_digits = 3")
        assert tag == "SET"
        _c2, _r, tag = client.query("RESET application_name")
        assert tag == "RESET"
        _c2, _r, tag = client.query(
            "SET SESSION CHARACTERISTICS AS TRANSACTION "
            "ISOLATION LEVEL READ COMMITTED")
        assert tag == "SET"
        # Flyway's user probe: SET ROLE / SET SESSION AUTHORIZATION no-ops
        for stmt in ("SET ROLE 'uc'", "SET SESSION AUTHORIZATION 'uc'",
                     "SET LOCAL ROLE uc", "RESET ROLE"):
            _c2, _r, tag = client.query(stmt)
            assert tag in ("SET", "RESET"), stmt
        # timeout GUCs stay refused (silently not enforcing would mislead)
        with pytest.raises(PgError):
            client.query("SET statement_timeout = 5000")
        # synchronous_commit semantics unchanged
        _c2, _r, tag = client.query("SET synchronous_commit = off")
        assert tag == "SET"
        cols, rows, _tag = client.query("SHOW synchronous_commit")
        assert decode_rows(cols, rows) == [["off"]]
    finally:
        client.close()


# -- wire: ALTER COLUMN TYPE rebuild ---------------------------------------------

def test_alter_column_type_rebuild(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE uc_function_params (id uuid, "
                     "type_json varchar(255), name text)")
        client.query("INSERT INTO uc_function_params VALUES "
                     "('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', "
                     "'{\"k\": 1}', 'p1')")
        # UC V2 migration shape
        _c2, _r, tag = client.query(
            "ALTER TABLE uc_function_params "
            "ALTER COLUMN type_json TYPE text")
        assert tag == "ALTER TABLE"
        # SET DATA TYPE variant
        _c2, _r, tag = client.query(
            "ALTER TABLE uc_function_params "
            "ALTER COLUMN type_json SET DATA TYPE text")
        assert tag == "ALTER TABLE"
        # data untouched
        cols, rows, _tag = client.query(
            "SELECT type_json, name FROM uc_function_params")
        assert decode_rows(cols, rows) == [['{"k": 1}', "p1"]]
    finally:
        client.close()


# -- wire: ILIKE ---------------------------------------------------------------------

def test_ilike_wire(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE people (name text)")
        client.query("INSERT INTO people VALUES ('Alice'), ('bob')")
        cols, rows, _tag = client.query(
            "SELECT name FROM people WHERE name ILIKE 'alice'")
        assert decode_rows(cols, rows) == [["Alice"]]
        # with a bind parameter (Hibernate shape)
        cols, rows, _tag = client.execute_extended(
            "SELECT name FROM people WHERE name ILIKE $1",
            params=["ALICE"], param_oids=[OID_TEXT])
        assert decode_rows(cols, rows) == [["Alice"]]
        cols, rows, _tag = client.query(
            "SELECT name FROM people WHERE name ILIKE '%o%'")
        assert decode_rows(cols, rows) == [["bob"]]
    finally:
        client.close()


# -- wire: FOR UPDATE strip ------------------------------------------------------------

def test_for_update_stripped(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE t (id integer)")
        client.query("INSERT INTO t VALUES (1), (2)")
        cols, rows, _tag = client.query("SELECT id FROM t FOR UPDATE")
        assert decode_rows(cols, rows) == [[1], [2]]
        cols, rows, _tag = client.query(
            "SELECT id FROM t WHERE id = 1 FOR UPDATE NOWAIT")
        assert decode_rows(cols, rows) == [[1]]
        # inside an explicit transaction
        client.query("BEGIN")
        cols, rows, _tag = client.query("SELECT id FROM t FOR UPDATE")
        assert decode_rows(cols, rows) == [[1], [2]]
        client.query("COMMIT")
    finally:
        client.close()


# -- wire: timestamp codec --------------------------------------------------------------

def test_timestamp_wire_roundtrip(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE events (id integer, "
                     "created_at timestamp(6), updated_at timestamptz)")
        # text params with declared timestamp OIDs (pgjdbc shape)
        _c2, _r2, tag = client.execute_extended(
            "INSERT INTO events VALUES ($1, $2, $3)",
            params=[1, "2027-01-01 20:42:13.069",
                    "2027-01-01 20:42:13.069+00"],
            param_oids=[OID_INT4, OID_TIMESTAMP, OID_TIMESTAMPTZ])
        assert tag.startswith("INSERT")
        cols, rows, _tag = client.query(
            "SELECT created_at, updated_at FROM events WHERE id = 1")
        assert decode_rows(cols, rows) == [
            ["2027-01-01 20:42:13.069", "2027-01-01 20:42:13.069+00"]]
        # range comparison on the int64 µs storage
        cols, rows, _tag = client.execute_extended(
            "SELECT id FROM events WHERE created_at > $1",
            params=["2020-01-01 00:00:00"], param_oids=[OID_TIMESTAMP])
        assert decode_rows(cols, rows) == [[1]]
        cols, rows, _tag = client.execute_extended(
            "SELECT id FROM events WHERE created_at > $1",
            params=["2030-01-01 00:00:00"], param_oids=[OID_TIMESTAMP])
        assert decode_rows(cols, rows) == []
        # binary param: PostgreSQL int64 µs since 2000-01-01
        us = parse_timestamp_us("2027-06-01 12:00:00")
        raw = struct.pack("!q", us + 946684800000000)
        _c2, _r2, tag = client.execute_extended(
            "INSERT INTO events VALUES ($1, $2, $3)",
            params=[2, raw, raw],
            param_oids=[OID_INT4, OID_TIMESTAMP, OID_TIMESTAMPTZ],
            param_fmts=[0, 1, 1])
        assert tag.startswith("INSERT")
        cols, rows, _tag = client.query(
            "SELECT created_at FROM events WHERE id = 2")
        assert decode_rows(cols, rows) == [["2027-06-01 12:00:00"]]
        # lenient TEXT storage (SQL literal) normalizes on the way out
        client.query("INSERT INTO events VALUES (3, "
                     "'2027-01-01 20:42:13.069', NULL)")
        cols, rows, _tag = client.query(
            "SELECT created_at FROM events WHERE id = 3")
        assert decode_rows(cols, rows) == [["2027-01-01 20:42:13.069"]]
    finally:
        client.close()


def test_timestamp_binary_copy(served):
    """Binary COPY into a timestamp column decodes through the codec
    (PostgreSQL int64 µs since 2000-01-01 wire form)."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE ts_copy (id integer, "
                     "happened timestamp)")
        us = parse_timestamp_us("2027-03-04 05:06:07.89")
        raw = struct.pack("!q", us + 946684800000000)
        payload = _binary_copy_payload([(1, raw)])
        client.copy_simple(
            "COPY ts_copy (id, happened) FROM STDIN (FORMAT BINARY)",
            payload)
        cols, rows, _tag = client.query("SELECT happened FROM ts_copy")
        assert decode_rows(cols, rows) == [["2027-03-04 05:06:07.89"]]
    finally:
        client.close()


def test_uc_shaped_ddl(served):
    """Condensed UC OSS baseline shapes: timestamp(6), oid, varchar(N),
    named constraints, CHECK with BETWEEN/IN - plus the V2 ALTER."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        _c2, _r, tag = client.query(
            "CREATE TABLE IF NOT EXISTS uc_tables ("
            "column_count integer, created_at timestamp(6), "
            "id uuid NOT NULL, url varchar(2048), "
            "comment varchar(65535), view_definition oid, "
            "PRIMARY KEY (id))")
        assert tag == "CREATE TABLE"
        _c2, _r, tag = client.query(
            "CREATE TABLE IF NOT EXISTS uc_columns ("
            "nullable boolean NOT NULL, ordinal_position smallint NOT NULL,"
            "id uuid NOT NULL, table_id uuid NOT NULL,"
            "type_name varchar(32) NOT NULL, type_text oid NOT NULL,"
            "PRIMARY KEY (id),"
            "CONSTRAINT uk_columns UNIQUE (table_id, ordinal_position),"
            "CONSTRAINT fk_columns FOREIGN KEY (table_id) "
            "REFERENCES uc_tables,"
            "CHECK (ordinal_position BETWEEN 0 AND 32767))")
        assert tag == "CREATE TABLE"
        _c2, _r, tag = client.query(
            "CREATE TABLE IF NOT EXISTS uc_credentials ("
            "purpose smallint NOT NULL CHECK (purpose BETWEEN 0 AND 0),"
            "credential_type varchar(255) NOT NULL "
            "CHECK (credential_type IN ('AWS_IAM_ROLE')),"
            "id uuid NOT NULL, credential oid NOT NULL,"
            "PRIMARY KEY (id))")
        assert tag == "CREATE TABLE"
        _c2, _r, tag = client.query(
            "CREATE INDEX IF NOT EXISTS idx_name ON uc_tables (id)")
        assert tag == "CREATE INDEX"
        # V2 migration
        _c2, _r, tag = client.query(
            "ALTER TABLE uc_columns ALTER COLUMN type_text TYPE text")
        assert tag == "ALTER TABLE"
    finally:
        client.close()


# -- wire: transaction-level advisory locks (Flyway migration lock) -----------------

def test_advisory_xact_lock_wire(served):
    """pg_try_advisory_xact_lock over the wire: refused for a second
    session while held, granted after the holder's COMMIT."""
    _c, port, _snap = served
    holder, contender = PGClient(port), PGClient(port)
    try:
        holder.query("BEGIN")
        cols, rows, _tag = holder.query(
            "SELECT pg_try_advisory_xact_lock(77431444244575)")
        assert decode_rows(cols, rows) == [["t"]]
        # Another session is refused while the transaction holds it.
        cols, rows, _tag = contender.query(
            "SELECT pg_try_advisory_xact_lock(77431444244575)")
        assert decode_rows(cols, rows) == [["f"]]
        # COMMIT releases the lock (as in PostgreSQL).
        holder.query("COMMIT")
        contender.query("BEGIN")
        cols, rows, _tag = contender.query(
            "SELECT pg_try_advisory_xact_lock(77431444244575)")
        assert decode_rows(cols, rows) == [["t"]]
        contender.query("ROLLBACK")
    finally:
        holder.close()
        contender.close()
