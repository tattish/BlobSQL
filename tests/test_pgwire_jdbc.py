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

import datetime as dt
import re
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
    # Absolute anchor: 2000-01-01 00:00:00 UTC is 0 on the wire.
    epoch_us = parse_timestamp_us("2000-01-01 00:00:00")
    assert TIMESTAMP_CODEC.encode_binary(epoch_us) == b"\x00" * 8
    assert TIMESTAMP_CODEC.decode_param(b"\x00" * 8, 1) == epoch_us
    us = parse_timestamp_us("2027-01-01 20:42:13.069")
    pg_us = us - 946684800000000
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


def test_rewrite_offset_fetch():
    """Hibernate 6 paginates with OFFSET/FETCH; SQLite wants LIMIT/OFFSET."""
    assert rewrite_sql("select id from t fetch first ? rows only") == \
        "select id from t LIMIT ?"
    assert rewrite_sql("select id from t fetch next 10 rows only") == \
        "select id from t LIMIT 10"
    assert rewrite_sql("select id from t fetch first 1 row only") == \
        "select id from t LIMIT 1"
    assert rewrite_sql(
        "select id from t offset ? rows fetch first ? rows only") == \
        "select id from t LIMIT ? OFFSET ?"
    assert rewrite_sql("select id from t offset 5 rows") == \
        "select id from t LIMIT -1 OFFSET 5"
    # native SQLite LIMIT/OFFSET and unrelated statements untouched
    assert rewrite_sql("select id from t limit 3 offset 2") == \
        "select id from t limit 3 offset 2"
    assert rewrite_sql("select * from t where x = 4") == \
        "select * from t where x = 4"


def test_offset_fetch_wire(served):
    """End-to-end: Hibernate-shaped pagination returns the right rows."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("create table page_t(id integer)")
        client.query("insert into page_t values (1),(2),(3),(4),(5)")
        cols, rows, _tag = client.query(
            "select id from page_t order by id "
            "offset 1 rows fetch first 2 rows only")
        assert decode_rows(cols, rows) == [[2], [3]]
        cols, rows, _tag = client.query(
            "select id from page_t order by id fetch first 1 row only")
        assert decode_rows(cols, rows) == [[1]]
    finally:
        client.close()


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


def test_character_length_function(served):
    """Hibernate's PostgreSQL dialect calls length() by its SQL-standard
    name character_length(); blobsql registers it as an alias."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        cols, rows, _tag = client.query(
            "select character_length('abc'), character_length(NULL)")
        assert decode_rows(cols, rows) == [[3, None]]
    finally:
        client.close()


def test_lock_timeout_guc(served):
    """lock_timeout maps to the write-lease wait (55P03 on expiry)."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        # UC/Hibernate shape: SET LOCAL inside a transaction
        client.query("BEGIN")
        _c2, _r, tag = client.query("SET LOCAL lock_timeout = '2s'")
        assert tag == "SET"
        cols, rows, _tag = client.query("SHOW lock_timeout")
        assert decode_rows(cols, rows) == [["2s"]]
        client.query("COMMIT")
        # transaction-scoped value is gone after COMMIT
        cols, rows, _tag = client.query("SHOW lock_timeout")
        assert decode_rows(cols, rows) == [["60s"]]
        # session scope, unit parsing, bare number = milliseconds
        client.query("SET lock_timeout = '1500ms'")
        cols, rows, _tag = client.query("SHOW lock_timeout")
        assert decode_rows(cols, rows) == [["1500ms"]]
        client.query("SET lock_timeout = 2000")
        cols, rows, _tag = client.query("SHOW lock_timeout")
        assert decode_rows(cols, rows) == [["2s"]]
        client.query("RESET lock_timeout")
        cols, rows, _tag = client.query("SHOW lock_timeout")
        assert decode_rows(cols, rows) == [["60s"]]
        # invalid values refused like PostgreSQL
        with pytest.raises(PgError):
            client.query("SET lock_timeout = 'abc'")
        with pytest.raises(PgError):
            client.query("SET lock_timeout = '-1s'")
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
        raw = struct.pack("!q", us - 946684800000000)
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
        raw = struct.pack("!q", us - 946684800000000)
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


# -- wire: Flyway history-table DDL (DEFAULT now()) --------------------------------

def test_flyway_history_table_ddl(served):
    """Flyway's uc_schema_history DDL verbatim: quoted "public".
    qualifier, varchar(N), TIMESTAMP NOT NULL DEFAULT now()."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        _c2, _r, tag = client.query(
            'CREATE TABLE "public"."uc_schema_history" ('
            ' "installed_rank" INT NOT NULL, "version" VARCHAR(50),'
            ' "description" VARCHAR(200) NOT NULL, "type" VARCHAR(20) NOT NULL,'
            ' "script" VARCHAR(1000) NOT NULL, "checksum" INTEGER,'
            ' "installed_by" VARCHAR(100) NOT NULL,'
            ' "installed_on" TIMESTAMP NOT NULL DEFAULT now(),'
            ' "execution_time" INTEGER NOT NULL, "success" BOOLEAN NOT NULL)')
        assert tag == "CREATE TABLE"
        client.query(
            'INSERT INTO "uc_schema_history" ("installed_rank", "version",'
            ' "description", "type", "script", "checksum", "installed_by",'
            ' "execution_time", "success") VALUES (1, NULL, "baseline",'
            ' "BASELINE", "baseline", NULL, "uc", 0, 1)')
        cols, rows, _tag = client.query(
            'SELECT "installed_on", "success" FROM "uc_schema_history"')
        (installed_on, success), = decode_rows(cols, rows)
        # DEFAULT now() landed in the timestamp storage form and reads
        # back through the timestamp codec as PostgreSQL text.
        assert re.match(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}",
                        installed_on), installed_on
        assert success in (True, "t", 1)
    finally:
        client.close()


# -- wire: binary result formats ----------------------------------------------------

def test_binary_result_formats_wire(served):
    """Bind may request binary results; encoders match PostgreSQL's
    binary forms (int8/float8 big-endian, bool one byte, uuid 16 raw
    bytes, timestamp int64 µs since 2000-01-01)."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        cols, rows, _tag = client.execute_extended(
            "SELECT id, name, price FROM items ORDER BY id",
            result_fmts=[1])
        oids = [oid for _n, oid in cols]
        assert oids == [20, 25, 701], oids  # int8, text, float8
        row1, row2 = rows
        assert row1[0] == struct.pack("!q", 1)
        assert row1[1] == b"apple"
        assert row1[2] == struct.pack("!d", 1.5)
        assert row2[0] == struct.pack("!q", 2)
        # bool, uuid and timestamp columns through their codecs
        client.query("CREATE TABLE bin_types (b BOOLEAN, u UUID, "
                     "ts TIMESTAMP)")
        client.query(
            "INSERT INTO bin_types VALUES (1, "
            "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', "
            "'2024-01-15 10:30:00')")
        cols, rows, _tag = client.execute_extended(
            "SELECT b, u, ts FROM bin_types", result_fmts=[1])
        b, u, ts = rows[0]
        assert b == b"\x01"
        assert u == bytes.fromhex("a0eebc999c0b4ef8bb6d6bb9bd380a11")
        # 2024-01-15 10:30:00 UTC in µs since 2000-01-01
        expect_us = int((dt.datetime(2024, 1, 15, 10, 30)
                         - dt.datetime(2000, 1, 1)).total_seconds()
                        * 1000000)
        assert ts == struct.pack("!q", expect_us)
        # numeric binary is refused loudly, not silently misencoded
        client.query("CREATE TABLE num_types (n NUMERIC)")
        client.query("INSERT INTO num_types VALUES (1.5)")
        with pytest.raises(PgError):
            client.execute_extended("SELECT n FROM num_types",
                                    result_fmts=[1])
    finally:
        client.close()
