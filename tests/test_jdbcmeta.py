"""Unity Catalog phase 2: jdbcmeta / altersql / ddlparse unit tests.

Covers the pgjdbc DatabaseMetaData + TypeInfoCache shape interception
(serve/jdbcmeta.py), the ALTER TABLE rebuild emulation
(serve/altersql.py) and the CREATE TABLE parsing / CHECK deparse rules
(serve/ddlparse.py). The expected strings come from Unity Catalog's own
schema-effects files and pgjdbc 42.7.4 sources (see
docs/unity-catalog-pgwire.md).
"""

from __future__ import annotations

import sqlite3

import pytest

from blobsql.serve import altersql, ddlparse, jdbcmeta
from blobsql.serve.ddlparse import constraintdef, parse_constraints


# -- ddlparse: constraint parsing ------------------------------------------------

UC_CREDENTIALS_DDL = """CREATE TABLE uc_credentials (
    purpose smallint not null check (purpose between 0 and 0),
    credential_type varchar(255) not null
        check (credential_type in ('AWS_IAM_ROLE')),
    id uuid not null,
    credential oid not null,
    primary key (id),
    constraint UKabc unique (credential_type, purpose),
    constraint FKxyz foreign key (credential) references uc_other
)"""


def test_parse_inline_and_table_constraints():
    cons = parse_constraints(UC_CREDENTIALS_DDL, "uc_credentials")
    by_kind = {}
    for c in cons:
        by_kind.setdefault(c.kind, []).append(c)
    # Inline CHECKs get PostgreSQL's auto names (table_firstcol_check).
    checks = {c.name: c for c in by_kind["check"]}
    assert set(checks) == {"uc_credentials_purpose_check",
                           "uc_credentials_credential_type_check"}
    assert checks["uc_credentials_purpose_check"].clause == \
        "purpose between 0 and 0"
    assert not checks["uc_credentials_purpose_check"].table_level
    # Table-level constraints keep their explicit names.
    assert by_kind["pk"][0].name == "uc_credentials_pkey"
    assert by_kind["pk"][0].table_level
    assert by_kind["unique"][0].name == "UKabc"
    assert by_kind["unique"][0].columns == ["credential_type", "purpose"]
    fk = by_kind["fk"][0]
    assert fk.name == "FKxyz"
    assert fk.ref_table == "uc_other"
    assert fk.ref_columns == []  # no column list in REFERENCES


def test_parse_quoted_constraint_name():
    ddl = ('CREATE TABLE t (id integer, CONSTRAINT "My PK" '
           'PRIMARY KEY (id))')
    cons = parse_constraints(ddl, "t")
    assert [c.name for c in cons] == ["My PK"]


def test_deparse_between():
    # Exact strings from UC's schema-effects/postgresql effect files.
    assert constraintdef("purpose between 0 and 0", "int2") == \
        "CHECK (((purpose >= 0) AND (purpose <= 0)))"
    assert constraintdef("data_type BETWEEN 0 AND 23", "int4") == \
        "CHECK (((data_type >= 0) AND (data_type <= 23)))"


def test_deparse_in_single_varchar():
    assert constraintdef("credential_type in ('AWS_IAM_ROLE')",
                         "varchar") == \
        "CHECK (((credential_type)::text = 'AWS_IAM_ROLE'::text))"


def test_deparse_in_multi_varchar():
    assert constraintdef(
        "credential_type in ('AWS_IAM_ROLE', 'S3_COMPATIBLE')",
        "varchar") == \
        ("CHECK (((credential_type)::text = ANY ((ARRAY['AWS_IAM_ROLE'"
         "::character varying, 'S3_COMPATIBLE'::character varying])"
         "::text[])))")


def test_deparse_fallback_verbatim():
    assert constraintdef("a > 1", "int4") == "CHECK ((a > 1))"


# -- type mapping ------------------------------------------------------------------

@pytest.mark.parametrize("decl,typname,typmod", [
    ("varchar(255)", "varchar", 259),
    ("varchar(65536)", "varchar", 65540),
    ("character varying(32)", "varchar", 36),
    ("varchar", "varchar", -1),
    ("timestamp(6)", "timestamp", 6),
    ("timestamp", "timestamp", -1),
    ("timestamp with time zone", "timestamptz", -1),
    ("integer", "int4", -1),
    ("int", "int4", -1),
    ("smallint", "int2", -1),
    ("bigint", "int8", -1),
    ("boolean", "bool", -1),
    ("oid", "oid", -1),
    ("uuid", "uuid", -1),
    ("text", "text", -1),
    ("numeric(10,2)", "numeric", (10 << 16) | 2 + 4),
    ("numeric", "numeric", -1),
    ("double precision", "float8", -1),
    ("real", "float4", -1),
    ("jsonb", "jsonb", -1),
    ("bytea", "bytea", -1),
    ("something_unknown", "text", -1),
    (None, "text", -1),
])
def test_typname_and_typmod(decl, typname, typmod):
    assert jdbcmeta._typname_and_typmod(decl) == (typname, typmod)


# -- shape matching ------------------------------------------------------------------

GET_COLUMNS_SQL = (
    "SELECT n.nspname,c.relname,a.attname,a.atttypid,a.attnotnull "
    "OR (t.typtype = 'd' AND t.typnotnull) AS attnotnull,a.atttypmod,"
    "a.attlen,t.typtypmod,row_number() OVER (PARTITION BY a.attrelid "
    "ORDER BY a.attnum) AS attnum, nullif(a.attidentity, '') as "
    "attidentity,nullif(a.attgenerated, '') as attgenerated,"
    "pg_catalog.pg_get_expr(def.adbin, def.adrelid) AS adsrc,"
    "dsc.description,t.typbasetype,t.typtype "
    "FROM pg_catalog.pg_namespace n "
    "JOIN pg_catalog.pg_class c ON (c.relnamespace = n.oid) "
    "JOIN pg_catalog.pg_attribute a ON (a.attrelid=c.oid) "
    "JOIN pg_catalog.pg_type t ON (a.atttypid = t.oid) "
    "LEFT JOIN pg_catalog.pg_attrdef def ON (a.attrelid=def.adrelid "
    "AND a.attnum = def.adnum) "
    "WHERE c.relkind in ('r','p','v','f','m') and a.attnum > 0 "
    "AND NOT a.attisdropped AND n.nspname LIKE 'public' "
    "AND c.relname LIKE 'uc_tables' ORDER BY nspname,c.relname,attnum")

GET_TABLES_SQL = (
    "SELECT NULL AS TABLE_CAT, n.nspname AS TABLE_SCHEM, "
    "c.relname AS TABLE_NAME, CASE n.nspname ~ '^pg_' "
    "WHEN true THEN CASE WHEN n.nspname = 'pg_catalog' THEN CASE c.relkind "
    "WHEN 'r' THEN 'SYSTEM TABLE' ELSE NULL END ELSE NULL END "
    "WHEN false THEN CASE c.relkind WHEN 'r' THEN 'TABLE' "
    "WHEN 'v' THEN 'VIEW' ELSE NULL END ELSE NULL END AS TABLE_TYPE, "
    "d.description AS REMARKS, '' as TYPE_CAT, '' as TYPE_SCHEM, "
    "'' as TYPE_NAME, '' AS SELF_REFERENCING_COL_NAME, "
    "'' AS REF_GENERATION FROM pg_catalog.pg_namespace n, "
    "pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_description d "
    "ON (c.oid = d.objoid AND d.objsubid = 0) "
    "WHERE c.relnamespace = n.oid AND n.nspname LIKE 'public' "
    "AND c.relname LIKE 'uc_%' AND (false  OR ( c.relkind = 'r' "
    "AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' ) ) "
    "ORDER BY TABLE_TYPE,TABLE_SCHEM,TABLE_NAME")

GET_PRIMARY_KEYS_SQL = (
    "SELECT result.TABLE_CAT, result.TABLE_SCHEM, result.TABLE_NAME, "
    "result.COLUMN_NAME, result.KEY_SEQ, result.PK_NAME FROM "
    "(SELECT NULL AS TABLE_CAT, n.nspname AS TABLE_SCHEM, "
    "ct.relname AS TABLE_NAME, a.attname AS COLUMN_NAME, "
    "(information_schema._pg_expandarray(i.indkey)).n AS KEY_SEQ, "
    "ci.relname AS PK_NAME, information_schema._pg_expandarray(i.indkey) "
    "AS KEYS, a.attnum AS A_ATTNUM FROM pg_catalog.pg_class ct "
    "JOIN pg_catalog.pg_attribute a ON (ct.oid = a.attrelid) "
    "JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid) "
    "JOIN pg_catalog.pg_index i ON ( a.attrelid = i.indrelid) "
    "JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) "
    "WHERE true AND n.nspname = 'public' AND ct.relname = 'uc_tables' "
    "AND i.indisprimary ) result where result.A_ATTNUM = (result.KEYS).x "
    "ORDER BY result.table_name, result.pk_name, result.key_seq")

GET_INDEX_INFO_SQL = (
    "SELECT tmp.TABLE_CAT, tmp.TABLE_SCHEM, tmp.TABLE_NAME, "
    "tmp.NON_UNIQUE, tmp.INDEX_QUALIFIER, tmp.INDEX_NAME, tmp.TYPE, "
    "tmp.ORDINAL_POSITION, trim(both '\"' from "
    "pg_catalog.pg_get_indexdef(tmp.CI_OID, tmp.ORDINAL_POSITION, false)) "
    "AS COLUMN_NAME, CASE tmp.AM_NAME WHEN 'btree' THEN CASE "
    "tmp.I_INDOPTION[tmp.ORDINAL_POSITION - 1] & 1::smallint WHEN 1 "
    "THEN 'D' ELSE 'A' END ELSE NULL END AS ASC_OR_DESC, "
    "tmp.CARDINALITY, tmp.PAGES, tmp.FILTER_CONDITION FROM "
    "(SELECT NULL AS TABLE_CAT, n.nspname AS TABLE_SCHEM, "
    "ct.relname AS TABLE_NAME, NOT i.indisunique AS NON_UNIQUE, "
    "NULL AS INDEX_QUALIFIER, ci.relname AS INDEX_NAME, "
    "CASE i.indisclustered WHEN true THEN 1 ELSE CASE am.amname "
    "WHEN 'hash' THEN 2 ELSE 3 END END AS TYPE, "
    "(information_schema._pg_expandarray(i.indkey)).n AS ORDINAL_POSITION, "
    "ci.reltuples AS CARDINALITY, ci.relpages AS PAGES, "
    "pg_catalog.pg_get_expr(i.indpred, i.indrelid) AS FILTER_CONDITION, "
    "ci.oid AS CI_OID, i.indoption AS I_INDOPTION, am.amname AS AM_NAME "
    "FROM pg_catalog.pg_class ct "
    "JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid) "
    "JOIN pg_catalog.pg_index i ON (ct.oid = i.indrelid) "
    "JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) "
    "JOIN pg_catalog.pg_am am ON (ci.relam = am.oid) WHERE true "
    "AND n.nspname = 'public' AND ct.relname = 'uc_tables' ) AS tmp "
    "ORDER BY NON_UNIQUE, TYPE, INDEX_NAME, ORDINAL_POSITION")

GET_IMPORTED_KEYS_SQL = (
    "SELECT NULL::text AS PKTABLE_CAT, pkn.nspname AS PKTABLE_SCHEM, "
    "pkc.relname AS PKTABLE_NAME, pka.attname AS PKCOLUMN_NAME, "
    "NULL::text AS FKTABLE_CAT, fkn.nspname AS FKTABLE_SCHEM, "
    "fkc.relname AS FKTABLE_NAME, fka.attname AS FKCOLUMN_NAME, "
    "pos.n AS KEY_SEQ, CASE con.confupdtype WHEN 'c' THEN 0 "
    "WHEN 'n' THEN 2 WHEN 'd' THEN 4 WHEN 'r' THEN 1 WHEN 'p' THEN 1 "
    "WHEN 'a' THEN 3 ELSE NULL END AS UPDATE_RULE, "
    "CASE con.confdeltype WHEN 'c' THEN 0 WHEN 'n' THEN 2 "
    "WHEN 'd' THEN 4 WHEN 'r' THEN 1 WHEN 'p' THEN 1 WHEN 'a' THEN 3 "
    "ELSE NULL END AS DELETE_RULE, con.conname AS FK_NAME, "
    "pkic.relname AS PK_NAME, CASE WHEN con.condeferrable AND "
    "con.condeferred THEN 5 WHEN con.condeferrable THEN 6 ELSE 7 END "
    "AS DEFERRABILITY FROM pg_catalog.pg_namespace pkn, "
    "pg_catalog.pg_class pkc, pg_catalog.pg_attribute pka, "
    "pg_catalog.pg_namespace fkn, pg_catalog.pg_class fkc, "
    "pg_catalog.pg_attribute fka, pg_catalog.pg_constraint con, "
    "pg_catalog.generate_series(1, 32) pos(n), pg_catalog.pg_class pkic "
    "WHERE pkn.oid = pkc.relnamespace AND pkc.oid = pka.attrelid "
    "AND pka.attnum = con.confkey[pos.n] AND con.confrelid = pkc.oid "
    "AND fkn.oid = fkc.relnamespace AND fkc.oid = fka.attrelid "
    "AND fka.attnum = con.conkey[pos.n] AND con.conrelid = fkc.oid "
    "AND con.contype = 'f' AND (pkic.relkind = 'i' OR pkic.relkind = 'I') "
    "AND pkic.oid = con.conindid AND fkn.nspname = 'public' "
    "AND fkc.relname = 'uc_columns' "
    "ORDER BY fkn.nspname,fkc.relname,con.conname,pos.n")

UC_CHECKS_SQL = (
    "select c.relname, pg_get_constraintdef(con.oid)\n"
    "from pg_constraint con\n"
    "join pg_class c on c.oid = con.conrelid\n"
    "join pg_namespace n on n.oid = c.relnamespace\n"
    "where con.contype = 'c' and n.nspname = current_schema()")

UC_COLUMN_DETAILS_SQL = (
    "select c.relname, a.attname, null, co.collname\n"
    "from pg_attribute a\n"
    "join pg_class c on c.oid = a.attrelid\n"
    "join pg_namespace n on n.oid = c.relnamespace\n"
    "join pg_collation co on co.oid = a.attcollation\n"
    "where n.nspname = current_schema() and a.attnum > 0 "
    "and co.collname <> 'default'")

UC_LATER_SCHEMA_SQL = (
    "SELECT n.nspname FROM pg_class c JOIN pg_namespace n "
    "ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p') "
    "AND c.relname LIKE 'uc\\_%' AND n.nspname = ANY "
    "(current_schemas(false)) AND n.nspname <> current_schema() "
    "AND NOT EXISTS (SELECT n.nspname FROM pg_class c JOIN "
    "pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN "
    "('r', 'p') AND c.relname LIKE 'uc\\_%' AND n.nspname = ANY "
    "(current_schemas(false)) AND n.nspname = current_schema() "
    "AND c.relname <> 'uc_schema_history') ORDER BY n.nspname LIMIT 1")

UC_CONSTRAINT_LOOKUP_SQL = (
    "SELECT con.conname\nFROM pg_constraint con\n"
    "JOIN pg_class c ON c.oid = con.conrelid\n"
    "JOIN pg_namespace n ON n.oid = c.relnamespace\n"
    "WHERE con.contype = 'c'\n"
    "AND n.nspname = current_schema()\n"
    "AND c.relname = ?\n"
    "AND pg_get_constraintdef(con.oid) = ?")

UC_CONSTRAINT_KEYS_SQL = (
    "SELECT t.relname, c.conname FROM pg_constraint c JOIN pg_class t"
    " ON t.oid = c.conrelid JOIN pg_namespace n"
    " ON n.oid = c.connamespace WHERE n.nspname = current_schema()")

UC_TAKEN_NAMES_SQL = (
    "SELECT CASE c.relkind WHEN 'r' THEN 'table' WHEN 'p' THEN "
    "'partitioned table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'view' "
    "WHEN 'S' THEN 'sequence' WHEN 'i' THEN 'index' WHEN 'I' THEN "
    "'index' ELSE 'relation' END, c.relname, t.relname FROM pg_class c "
    "JOIN pg_namespace n ON n.oid = c.relnamespace LEFT JOIN pg_index x "
    "ON x.indexrelid = c.oid LEFT JOIN pg_class t ON t.oid = x.indrelid "
    "WHERE n.nspname = current_schema() UNION ALL SELECT 'type', "
    "y.typname, NULL FROM pg_type y JOIN pg_namespace m "
    "ON m.oid = y.typnamespace WHERE m.nspname = current_schema() "
    "AND y.typrelid = 0 AND y.typcategory <> 'A'")

PGJDBC_TYPEINFO_SQL = (
    "SELECT typinput='pg_catalog.array_in'::regproc as is_array, "
    "typtype, typname, pg_type.oid FROM pg_catalog.pg_type "
    "LEFT JOIN (select ns.oid as nspoid, ns.nspname, r.r from "
    "pg_namespace as ns join ( select s.r, "
    "(current_schemas(false))[s.r] as nspname from "
    "generate_series(1, array_upper(current_schemas(false), 1)) as s(r) ) "
    "as r using ( nspname ) ) as sp ON sp.nspoid = typnamespace "
    "WHERE pg_type.oid = ? ORDER BY sp.r, pg_type.oid DESC;")

PGJDBC_TYPENAME_SQL = (
    "SELECT n.nspname = ANY(current_schemas(true)), n.nspname, "
    "t.typname FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n "
    "ON t.typnamespace = n.oid WHERE t.oid = ?")

PGJDBC_OID_BY_NAME_SQL = (
    "SELECT pg_type.oid, typname FROM pg_catalog.pg_type LEFT JOIN "
    "(select ns.oid as nspoid, ns.nspname, r.r from pg_namespace as ns "
    "join ( select s.r, (current_schemas(false))[s.r] as nspname from "
    "generate_series(1, array_upper(current_schemas(false), 1)) as s(r) ) "
    "as r using ( nspname ) ) as sp ON sp.nspoid = typnamespace "
    "WHERE typname = ? ORDER BY sp.r, pg_type.oid DESC LIMIT 1;")

GET_SCHEMAS_SQL = (
    "SELECT nspname AS TABLE_SCHEM, NULL AS TABLE_CATALOG "
    "FROM pg_catalog.pg_namespace WHERE nspname <> 'pg_toast' "
    "AND (nspname !~ '^pg_temp_' OR nspname = "
    "(pg_catalog.current_schemas(true))[1]) ORDER BY TABLE_SCHEM")

GET_CATALOGS_SQL = (
    "SELECT datname AS TABLE_CAT FROM pg_catalog.pg_database "
    "WHERE datallowconn = true ORDER BY datname")


@pytest.mark.parametrize("sql,kind", [
    (GET_COLUMNS_SQL, "columns"),
    (GET_TABLES_SQL, "tables"),
    (GET_PRIMARY_KEYS_SQL, "primary_keys"),
    (GET_INDEX_INFO_SQL, "index_info"),
    (GET_IMPORTED_KEYS_SQL, "imported_keys"),
    (UC_CHECKS_SQL, "checks"),
    (UC_COLUMN_DETAILS_SQL, "column_details"),
    (UC_LATER_SCHEMA_SQL, "later_schema"),
    (UC_CONSTRAINT_LOOKUP_SQL, "constraint_lookup"),
    (UC_CONSTRAINT_KEYS_SQL, "constraint_keys"),
    (UC_TAKEN_NAMES_SQL, "taken_names"),
    (PGJDBC_TYPEINFO_SQL, "typeinfo_by_oid"),
    (PGJDBC_TYPENAME_SQL, "typename_by_oid"),
    (PGJDBC_OID_BY_NAME_SQL, "oid_by_typename_simple"),
    (GET_SCHEMAS_SQL, "schemas"),
    (GET_CATALOGS_SQL, "catalogs"),
    ("SELECT pg_try_advisory_lock(123)", "advisory_try"),
    ("SELECT true FROM pg_advisory_lock(123)", "advisory_lock_from"),
    ("SELECT pg_advisory_unlock(123)", "advisory_unlock"),
    ("SELECT pg_try_advisory_xact_lock(123)", "advisory_xact_try"),
    ("SELECT pg_advisory_xact_lock(123)", "advisory_xact_lock"),
    ("select string_agg(word, ',') from pg_catalog.pg_get_keywords() "
     "where word <> ALL ('{a,abs,select}')", "hibernate_keywords"),
    ("SELECT 1", None),
    ("SELECT * FROM uc_tables", None),
    ("CREATE TABLE t (id integer)", None),
])
def test_match(sql, kind):
    assert jdbcmeta.match(sql) == kind


# -- answers on a UC-shaped schema -----------------------------------------------------

@pytest.fixture
def uc_conn():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE uc_tables ("
                 "column_count integer, created_at timestamp(6), "
                 "id uuid NOT NULL, url varchar(2048), "
                 "comment varchar(65535), view_definition oid, "
                 "PRIMARY KEY (id))")
    conn.execute("CREATE TABLE uc_columns ("
                 "nullable boolean NOT NULL, "
                 "ordinal_position smallint NOT NULL, "
                 "id uuid NOT NULL, table_id uuid NOT NULL, "
                 "name varchar(255), "
                 "type_name varchar(32) NOT NULL, type_text oid NOT NULL, "
                 "type_json text NOT NULL, "
                 "PRIMARY KEY (id), "
                 "CONSTRAINT UKacw UNIQUE (table_id, ordinal_position, "
                 "name), "
                 "CONSTRAINT FK1x FOREIGN KEY (table_id) "
                 "REFERENCES uc_tables)")
    conn.execute("CREATE TABLE uc_credentials ("
                 "purpose smallint NOT NULL "
                 "CHECK (purpose BETWEEN 0 AND 0), "
                 "credential_type varchar(255) NOT NULL "
                 "CHECK (credential_type IN ('AWS_IAM_ROLE')), "
                 "id uuid NOT NULL, credential oid NOT NULL, "
                 "PRIMARY KEY (id))")
    conn.execute("CREATE INDEX idx_name ON uc_tables (column_count)")
    yield conn
    conn.close()


def test_answer_tables(uc_conn):
    cols, rows, oids = jdbcmeta.answer("tables", uc_conn, GET_TABLES_SQL,
                                       [], "db", None)
    assert cols[:4] == ["TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME",
                        "TABLE_TYPE"]
    names = {r[2] for r in rows}
    # types filter relkind='r' keeps tables; LIKE 'uc_%' keeps uc_ tables.
    assert names == {"uc_tables", "uc_columns", "uc_credentials"}
    assert all(r[3] == "TABLE" for r in rows)
    # 42.7.14 selects current_database() AS TABLE_CAT; 42.7.4 used NULL.
    assert all(r[0] == "db" and r[1] == "public" for r in rows)


def test_answer_tables_42714_params(uc_conn):
    # pgjdbc 42.7.14 shape: quoted aliases, patterns as bind params.
    sql = ("SELECT current_database() AS \"TABLE_CAT\", n.nspname AS "
           "\"TABLE_SCHEM\", c.relname AS \"TABLE_NAME\", CASE c.relkind "
           "WHEN 'r' THEN 'TABLE' WHEN 'v' THEN 'VIEW' ELSE NULL END "
           "AS \"TABLE_TYPE\", d.description AS \"REMARKS\" FROM "
           "pg_catalog.pg_namespace n, pg_catalog.pg_class c WHERE "
           "c.relnamespace = n.oid AND n.nspname LIKE ? AND c.relname "
           "LIKE ? AND (false  OR ( c.relkind = 'r' )) "
           "ORDER BY \"TABLE_TYPE\",\"TABLE_SCHEM\",\"TABLE_NAME\"")
    cols, rows, oids = jdbcmeta.answer("tables", uc_conn, sql,
                                       ["public", "uc\\_%"], "db", None)
    assert jdbcmeta.match(sql) == "tables"
    names = {r[2] for r in rows}
    assert names == {"uc_tables", "uc_columns", "uc_credentials"}


def test_answer_columns(uc_conn):
    cols, rows, oids = jdbcmeta.answer("columns", uc_conn, GET_COLUMNS_SQL,
                                       [], "db", None)
    assert cols[0] == "nspname" and cols[3] == "atttypid"
    by_name = {r[2]: r for r in rows}
    # PG semantics: integer -> int4 (23), smallint -> int2 (21),
    # timestamp(6) -> 1114 with typmod 6, varchar(2048) -> 1043/2052.
    assert by_name["column_count"][3] == 23
    assert by_name["created_at"][3] == 1114
    assert by_name["created_at"][5] == 6
    assert by_name["url"][3] == 1043
    assert by_name["url"][5] == 2052
    assert by_name["id"][3] == 2950
    assert by_name["view_definition"][3] == 26
    assert by_name["id"][4] is True   # attnotnull
    assert by_name["url"][4] is False
    assert [r[8] for r in rows] == list(range(1, len(rows) + 1))


def test_answer_primary_keys(uc_conn):
    cols, rows, oids = jdbcmeta.answer("primary_keys", uc_conn,
                                       GET_PRIMARY_KEYS_SQL, [], "db", None)
    assert cols == ["TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME",
                    "COLUMN_NAME", "KEY_SEQ", "PK_NAME"]
    assert rows == [("db", "public", "uc_tables", "id", 1,
                     "uc_tables_pkey")]


def test_answer_primary_keys_42714(uc_conn):
    # 42.7.14 shape: pg_constraint based, quoted aliases, bind params.
    sql = ("SELECT result.TABLE_CAT AS \"TABLE_CAT\", result.TABLE_SCHEM "
           "AS \"TABLE_SCHEM\", result.TABLE_NAME AS \"TABLE_NAME\", "
           "result.COLUMN_NAME AS \"COLUMN_NAME\", result.KEY_SEQ AS "
           "\"KEY_SEQ\", result.PK_NAME AS \"PK_NAME\" FROM (SELECT "
           "current_database() AS TABLE_CAT, n.nspname AS TABLE_SCHEM, "
           "ct.relname AS TABLE_NAME, a.attname AS COLUMN_NAME, "
           "(information_schema._pg_expandarray(con.conkey)).n AS KEY_SEQ, "
           "con.conname AS PK_NAME, "
           "information_schema._pg_expandarray(con.conkey) AS KEYS, "
           "a.attnum AS A_ATTNUM FROM pg_catalog.pg_constraint con JOIN "
           "pg_catalog.pg_class ct ON (con.conrelid = ct.oid) JOIN "
           "pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid) JOIN "
           "pg_catalog.pg_attribute a ON (a.attrelid = ct.oid) WHERE "
           "con.contype = 'p' AND n.nspname = ? AND ct.relname = ? ) "
           "result where result.A_ATTNUM = (result.KEYS).x ORDER BY "
           "result.table_name, result.pk_name, result.key_seq")
    assert jdbcmeta.match(sql) == "primary_keys"
    cols, rows, oids = jdbcmeta.answer("primary_keys", uc_conn, sql,
                                       ["public", "uc_columns"], "db", None)
    assert rows == [("db", "public", "uc_columns", "id", 1,
                     "uc_columns_pkey")]


def test_answer_index_info(uc_conn):
    cols, rows, oids = jdbcmeta.answer("index_info", uc_conn,
                                       GET_INDEX_INFO_SQL, [], "db", None)
    assert "NON_UNIQUE" in cols and "FILTER_CONDITION" in cols
    # The query filters ct.relname = 'uc_tables'.
    by_index = {}
    for r in rows:
        by_index.setdefault(r[5], []).append(r)
    assert set(by_index) == {"uc_tables_pkey", "idx_name"}
    # PK index reported under its PostgreSQL name.
    pk_row = by_index["uc_tables_pkey"][0]
    assert pk_row[3] is False  # NON_UNIQUE
    assert pk_row[8] == "id"
    assert pk_row[7] == 1
    # Explicit index keeps its name and is non-unique.
    assert by_index["idx_name"][0][3] is True
    assert by_index["idx_name"][0][8] == "column_count"
    # A uc_columns-filtered query reports the named unique constraint.
    sql_columns = GET_INDEX_INFO_SQL.replace("'uc_tables'", "'uc_columns'")
    _c, rows2, _o = jdbcmeta.answer("index_info", uc_conn, sql_columns,
                                    [], "db", None)
    names = {r[5] for r in rows2}
    assert "UKacw" in names
    assert sum(1 for r in rows2 if r[5] == "UKacw") == 3


def test_answer_imported_keys(uc_conn):
    cols, rows, oids = jdbcmeta.answer("imported_keys", uc_conn,
                                       GET_IMPORTED_KEYS_SQL, [], "db", None)
    assert cols[0] == "PKTABLE_CAT" and cols[13] == "DEFERRABILITY"
    assert len(rows) == 1
    row = rows[0]
    assert row[0] == "db" and row[4] == "db"   # *_TABLE_CAT = catalog
    assert row[2] == "uc_tables"          # PKTABLE_NAME
    assert row[3] == "id"                 # PKCOLUMN_NAME (parent PK)
    assert row[6] == "uc_columns"         # FKTABLE_NAME
    assert row[7] == "table_id"           # FKCOLUMN_NAME
    assert row[8] == 1                    # KEY_SEQ
    assert row[9] == 3 and row[10] == 3   # NO ACTION rules
    assert row[11] == "FK1x"              # FK_NAME
    assert row[12] == "uc_tables_pkey"    # PK_NAME
    assert row[13] == 7                   # not deferrable


def test_answer_checks(uc_conn):
    cols, rows, oids = jdbcmeta.answer("checks", uc_conn, UC_CHECKS_SQL,
                                       [], "db", None)
    assert cols == ["relname", "pg_get_constraintdef"]
    rendered = sorted(r[1] for r in rows if r[0] == "uc_credentials")
    assert rendered == [
        "CHECK (((credential_type)::text = 'AWS_IAM_ROLE'::text))",
        "CHECK (((purpose >= 0) AND (purpose <= 0)))",
    ]


def test_answer_constraint_lookup(uc_conn):
    expected = "CHECK (((purpose >= 0) AND (purpose <= 0)))"
    cols, rows, oids = jdbcmeta.answer(
        "constraint_lookup", uc_conn, UC_CONSTRAINT_LOOKUP_SQL,
        ["uc_credentials", expected], "db", None)
    assert rows == [("uc_credentials_purpose_check",)]
    # No match for a clause that is not present.
    _c, rows2, _o = jdbcmeta.answer(
        "constraint_lookup", uc_conn, UC_CONSTRAINT_LOOKUP_SQL,
        ["uc_credentials", "CHECK (((purpose >= 0) AND (purpose <= 1)))"],
        "db", None)
    assert rows2 == []


def test_answer_constraint_keys(uc_conn):
    cols, rows, oids = jdbcmeta.answer("constraint_keys", uc_conn,
                                       UC_CONSTRAINT_KEYS_SQL, [], "db",
                                       None)
    keys = set(rows)
    assert ("uc_tables", "uc_tables_pkey") in keys
    assert ("uc_columns", "UKacw") in keys
    assert ("uc_columns", "FK1x") in keys
    assert ("uc_credentials", "uc_credentials_purpose_check") in keys


def test_answer_taken_names(uc_conn):
    cols, rows, oids = jdbcmeta.answer("taken_names", uc_conn,
                                       UC_TAKEN_NAMES_SQL, [], "db", None)
    assert ("table", "uc_tables", None) in rows
    assert ("index", "idx_name", "uc_tables") in rows
    assert ("index", "uc_tables_pkey", "uc_tables") in rows


def test_answer_typeinfo_by_oid(uc_conn):
    cols, rows, oids = jdbcmeta.answer("typeinfo_by_oid", uc_conn,
                                       PGJDBC_TYPEINFO_SQL, [2950], "db",
                                       None)
    assert cols == ["is_array", "typtype", "typname", "oid"]
    assert rows == [(False, "b", "uuid", 2950)]
    _c, rows2, _o = jdbcmeta.answer("typeinfo_by_oid", uc_conn,
                                    PGJDBC_TYPEINFO_SQL, [999999], "db",
                                    None)
    assert rows2 == []


def test_answer_typename_by_oid(uc_conn):
    cols, rows, oids = jdbcmeta.answer("typename_by_oid", uc_conn,
                                       PGJDBC_TYPENAME_SQL, [2950], "db",
                                       None)
    assert rows == [(True, "pg_catalog", "uuid")]


def test_answer_oid_by_typename(uc_conn):
    cols, rows, oids = jdbcmeta.answer("oid_by_typename_simple", uc_conn,
                                       PGJDBC_OID_BY_NAME_SQL, ["uuid"],
                                       "db", None)
    assert rows == [(2950, "uuid")]
    _c, rows2, _o = jdbcmeta.answer("oid_by_typename_simple", uc_conn,
                                    PGJDBC_OID_BY_NAME_SQL, ["nope"],
                                    "db", None)
    assert rows2 == []


def test_answer_schemas_and_catalogs(uc_conn):
    cols, rows, oids = jdbcmeta.answer("schemas", uc_conn, GET_SCHEMAS_SQL,
                                       [], "db", None)
    assert rows == [("public", "db")]
    cols, rows, oids = jdbcmeta.answer("catalogs", uc_conn, GET_CATALOGS_SQL,
                                       [], "mydb", None)
    assert rows == [("mydb",)]


def test_answer_empty_shapes(uc_conn):
    assert jdbcmeta.answer("column_details", uc_conn,
                            UC_COLUMN_DETAILS_SQL, [], "db", None)[1] == []
    assert jdbcmeta.answer("later_schema", uc_conn, UC_LATER_SCHEMA_SQL,
                           [], "db", None)[1] == []


# -- advisory locks ----------------------------------------------------------------------

def test_advisory_lock_cycle():
    holder_a, holder_b = object(), object()
    cols, rows, oids = jdbcmeta.answer(
        "advisory_try", None, "SELECT pg_try_advisory_lock(42)", [], "", 
        holder_a)
    assert rows == [(True,)]
    # Same holder re-enters; another holder is refused.
    assert jdbcmeta.answer("advisory_try", None,
                           "SELECT pg_try_advisory_lock(42)", [], "",
                           holder_a)[1] == [(True,)]
    assert jdbcmeta.answer("advisory_try", None,
                           "SELECT pg_try_advisory_lock(42)", [], "",
                           holder_b)[1] == [(False,)]
    # Unlock once (count 2 -> 1): still held.
    assert jdbcmeta.answer("advisory_unlock", None,
                           "SELECT pg_advisory_unlock(42)", [], "",
                           holder_a)[1] == [(True,)]
    assert jdbcmeta.answer("advisory_try", None,
                           "SELECT pg_try_advisory_lock(42)", [], "",
                           holder_b)[1] == [(False,)]
    # Final unlock releases; a different holder never held it.
    assert jdbcmeta.answer("advisory_unlock", None,
                           "SELECT pg_advisory_unlock(42)", [], "",
                           holder_b)[1] == [(False,)]
    assert jdbcmeta.answer("advisory_unlock", None,
                           "SELECT pg_advisory_unlock(42)", [], "",
                           holder_a)[1] == [(True,)]
    assert jdbcmeta.answer("advisory_try", None,
                           "SELECT pg_try_advisory_lock(42)", [], "",
                           holder_b)[1] == [(True,)]
    jdbcmeta.answer("advisory_unlock", None,
                    "SELECT pg_advisory_unlock(42)", [], "", holder_b)


def test_advisory_lock_from_shape():
    holder = object()
    cols, rows, oids = jdbcmeta.answer(
        "advisory_lock_from", None, "SELECT true FROM pg_advisory_lock(7)",
        [], "", holder)
    assert rows == [(True,)]
    jdbcmeta.answer("advisory_unlock", None, "SELECT pg_advisory_unlock(7)",
                    [], "", holder)


def test_advisory_xact_lock_cycle():
    """Transaction-level locks (Flyway's migration lock): refused for
    other holders, re-entrant for the owner, released at tx end."""
    holder_a, holder_b = object(), object()
    cols, rows, oids = jdbcmeta.answer(
        "advisory_xact_try", None,
        "SELECT pg_try_advisory_xact_lock(77431444244575)", [], "",
        holder_a)
    assert cols == ["pg_try_advisory_xact_lock"] and oids == [16]
    assert rows == [(True,)]
    # Same holder re-enters; another holder is refused.
    assert jdbcmeta.answer("advisory_xact_try", None,
                           "SELECT pg_try_advisory_xact_lock(77431444244575)",
                           [], "", holder_a)[1] == [(True,)]
    assert jdbcmeta.answer("advisory_xact_try", None,
                           "SELECT pg_try_advisory_xact_lock(77431444244575)",
                           [], "", holder_b)[1] == [(False,)]
    # Session-level unlock does NOT release an xact lock (as in PG).
    assert jdbcmeta.answer("advisory_unlock", None,
                           "SELECT pg_advisory_unlock(77431444244575)",
                           [], "", holder_a)[1] == [(False,)]
    assert jdbcmeta.answer("advisory_xact_try", None,
                           "SELECT pg_try_advisory_xact_lock(77431444244575)",
                           [], "", holder_b)[1] == [(False,)]
    # Transaction end releases; the blocking holder can now take it.
    jdbcmeta.release_xact_locks(holder_a)
    assert jdbcmeta.answer("advisory_xact_try", None,
                           "SELECT pg_try_advisory_xact_lock(77431444244575)",
                           [], "", holder_b)[1] == [(True,)]
    jdbcmeta.release_xact_locks(holder_b)


def test_advisory_xact_lock_blocking_shape():
    holder = object()
    cols, rows, oids = jdbcmeta.answer(
        "advisory_xact_lock", None,
        "SELECT pg_advisory_xact_lock(99)", [], "", holder)
    assert rows == [(None,)] and oids == [25]
    jdbcmeta.release_xact_locks(holder)


def test_session_locks_released_on_close():
    holder_a, holder_b = object(), object()
    jdbcmeta.answer("advisory_try", None, "SELECT pg_try_advisory_lock(5)",
                    [], "", holder_a)
    assert jdbcmeta.answer("advisory_try", None,
                           "SELECT pg_try_advisory_lock(5)", [], "",
                           holder_b)[1] == [(False,)]
    jdbcmeta.release_session_locks(holder_a)
    assert jdbcmeta.answer("advisory_try", None,
                           "SELECT pg_try_advisory_lock(5)", [], "",
                           holder_b)[1] == [(True,)]
    jdbcmeta.release_session_locks(holder_b)


def test_hibernate_keywords_answer():
    """Hibernate's keyword query is answered with the literal's word list
    as one comma-joined string_agg row."""
    sql = ("select string_agg(word, ',') from pg_catalog.pg_get_keywords() "
           "where word <> ALL ('{a,abs,select,\"null\"}')")
    cols, rows, oids = jdbcmeta.answer("hibernate_keywords", None, sql,
                                       [], "", object())
    assert cols == ["string_agg"] and oids == [25]
    assert rows == [("a,abs,select,\"null\"",)]


# -- altersql: ALTER TABLE rebuild ------------------------------------------------------

def test_alter_column_type_rebuilds_and_preserves_data():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (id integer primary key, "
                 "c varchar(255), d text)")
    conn.execute("CREATE INDEX idx_c ON t (c)")
    conn.execute("INSERT INTO t VALUES (1, 'a', 'b')")
    assert altersql.try_alter(
        conn, "ALTER TABLE t ALTER COLUMN c TYPE varchar(65536)")
    ddl = conn.execute(
        "SELECT sql FROM sqlite_master WHERE name='t'").fetchone()[0]
    assert "varchar(65536)" in ddl
    assert conn.execute("SELECT * FROM t").fetchall() == [(1, "a", "b")]
    # Explicit indexes survive the rebuild.
    assert conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' "
        "AND name='idx_c'").fetchone() is not None
    conn.close()


def test_alter_column_type_using_ignored():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (id uuid, credential oid)")
    conn.execute("INSERT INTO t VALUES ('x', 'y')")
    assert altersql.try_alter(
        conn, "ALTER TABLE t ALTER COLUMN credential TYPE text "
              "USING convert_from(lo_get(credential), 'UTF8')")
    ddl = conn.execute(
        "SELECT sql FROM sqlite_master WHERE name='t'").fetchone()[0]
    assert "credential text" in ddl
    assert conn.execute("SELECT * FROM t").fetchall() == [("x", "y")]
    conn.close()


def test_add_constraint_check_enforced():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (id integer, data_type integer)")
    assert altersql.try_alter(
        conn, "ALTER TABLE t ADD CONSTRAINT t_data_type_range "
              "CHECK (data_type BETWEEN 0 AND 23)")
    conn.execute("INSERT INTO t VALUES (1, 5)")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO t VALUES (2, 99)")
    conn.close()


def test_drop_inline_check_constraint():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (id integer, data_type integer not null "
                 "check (data_type between 0 and 21))")
    assert altersql.try_alter(
        conn, 'ALTER TABLE t DROP CONSTRAINT "t_data_type_check"')
    ddl = conn.execute(
        "SELECT sql FROM sqlite_master WHERE name='t'").fetchone()[0]
    assert "check" not in ddl.lower()
    # The widened value is accepted once the old check is gone.
    conn.execute("INSERT INTO t VALUES (1, 23)")
    conn.close()


def test_drop_and_add_constraint_one_statement():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (id integer, credential_type varchar(255) "
                 "not null check (credential_type in ('AWS_IAM_ROLE')))")
    assert altersql.try_alter(
        conn,
        "ALTER TABLE t DROP CONSTRAINT t_credential_type_check, "
        "ADD CONSTRAINT t_credential_type_check CHECK (credential_type "
        "IN ('AWS_IAM_ROLE', 'S3_COMPATIBLE'))")
    conn.execute("INSERT INTO t VALUES (1, 'S3_COMPATIBLE')")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO t VALUES (2, 'NOPE')")
    cons = parse_constraints(conn.execute(
        "SELECT sql FROM sqlite_master WHERE name='t'").fetchone()[0], "t")
    names = [c.name for c in cons if c.kind == "check"]
    assert names == ["t_credential_type_check"]
    conn.close()


def test_add_unique_constraint():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (id integer, email text)")
    conn.execute("INSERT INTO t VALUES (1, 'a@x')")
    assert altersql.try_alter(
        conn, "ALTER TABLE t ADD CONSTRAINT t_email_key UNIQUE (email)")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO t VALUES (2, 'a@x')")
    conn.close()


def test_pure_add_column_falls_through():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (id integer)")
    assert not altersql.try_alter(
        conn, "ALTER TABLE t ADD COLUMN endpoint varchar(2048)")
    assert not altersql.try_alter(conn, "ALTER TABLE t RENAME TO t2")
    assert not altersql.try_alter(conn, "SELECT 1")
    conn.close()


def test_drop_missing_constraint_raises():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (id integer)")
    from blobsql.serve import UnsupportedStatement
    with pytest.raises(UnsupportedStatement):
        altersql.try_alter(conn, "ALTER TABLE t DROP CONSTRAINT nope")
    conn.close()


def test_rebuild_preserves_fk_references():
    # blobsql connections default to foreign_keys off (UC never enables
    # it): the rebuild must not rewrite children's REFERENCES clauses.
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE parent (id integer primary key)")
    conn.execute("CREATE TABLE child (id integer primary key, "
                 "parent_id integer REFERENCES parent(id))")
    conn.execute("INSERT INTO parent VALUES (1)")
    conn.execute("INSERT INTO child VALUES (1, 1)")
    assert altersql.try_alter(
        conn, "ALTER TABLE parent ALTER COLUMN id TYPE bigint")
    child_ddl = conn.execute(
        "SELECT sql FROM sqlite_master WHERE name='child'").fetchone()[0]
    assert "REFERENCES parent(id)" in child_ddl
    assert conn.execute("SELECT * FROM child").fetchall() == [(1, 1)]
    assert conn.execute("SELECT * FROM parent").fetchall() == [(1,)]
    fk = conn.execute("PRAGMA foreign_key_list(child)").fetchall()
    assert fk and fk[0][2] == "parent"
    conn.close()


def test_rebuild_with_fk_on_and_empty_parent():
    # Enforcement on but no rows to violate: the DROP succeeds and
    # enforcement is still on afterwards.
    conn = sqlite3.connect(":memory:")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("CREATE TABLE parent (id integer primary key)")
    conn.execute("CREATE TABLE child (id integer primary key, "
                 "parent_id integer REFERENCES parent(id))")
    assert altersql.try_alter(
        conn, "ALTER TABLE parent ALTER COLUMN id TYPE bigint")
    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    conn.execute("INSERT INTO parent VALUES (1)")
    conn.execute("INSERT INTO child VALUES (1, 1)")
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO child VALUES (2, 99)")
    conn.close()
