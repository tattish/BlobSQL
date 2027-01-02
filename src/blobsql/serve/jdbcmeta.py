"""pgjdbc / Unity Catalog metadata interception (Unity Catalog phase 2).

pgjdbc's DatabaseMetaData methods and TypeInfoCache issue fixed-shape SQL
against pg_catalog that relies on PostgreSQL-only machinery SQLite cannot
execute (set-returning functions such as information_schema._pg_expandarray,
array subscripting, generate_series, current_schemas()). Unity Catalog's
SchemaMigrator and its Java migration steps issue a few more shapes of the
same kind, and both take PostgreSQL advisory locks. blobsql answers those
statements in the ephemeral Python process from a catalog model built on
sqlite_master + PRAGMAs.

Per the architectural rule in docs/unity-catalog-pgwire.md the emulation
holds no authoritative state: the model is rebuilt from the caller's
connection on every call (so uncommitted transaction state is visible),
advisory locks are process-local exactly like PostgreSQL's own (they live
in the server's shared memory, not on disk), and a future step could push
the answers down into the emulated catalog tables of serve/__init__.py.

Statements that match no shape here fall through to the normal execution
path, where the emulated information_schema / pg_catalog attached
databases of serve/__init__.py answer whatever they can.
"""

from __future__ import annotations

import re
import threading

from . import quote_ident
from .ddlparse import Constraint, constraintdef, parse_constraints

# -- type mapping (PostgreSQL semantics, not SQLite affinity) ------------------
#
# serve/__init__.py maps declared types by SQLite affinity (INTEGER ->
# int8) for wire result OIDs; JDBC metadata must report what PostgreSQL
# would report for the same DDL (integer -> int4, smallint -> int2), so
# this module keeps its own mapping. Unknown declarations map to text.

_TYPENAME_OID = {
    "bool": 16, "bytea": 17, "int8": 20, "int2": 21, "int4": 23,
    "text": 25, "oid": 26, "float4": 700, "float8": 701, "varchar": 1043,
    "date": 1082, "timestamp": 1114, "timestamptz": 1184, "numeric": 1700,
    "uuid": 2950, "json": 114, "jsonb": 3802,
}

_ARRAY_OID = {
    "_bool": 1000, "_bytea": 1001, "_int2": 1005, "_int4": 1007,
    "_text": 1009, "_varchar": 1015, "_int8": 1016, "_float4": 1021,
    "_float8": 1022, "_uuid": 2951, "_timestamp": 1115, "_date": 1182,
    "_timestamptz": 1185, "_numeric": 1231, "_oid": 1028, "_json": 199,
    "_jsonb": 3807,
}

_ATTLEN = {
    "int2": 2, "int4": 4, "int8": 8, "bool": 1, "float4": 4, "float8": 8,
    "date": 4, "timestamp": 8, "timestamptz": 8, "uuid": 16, "oid": 4,
}

_TYPE_RULES = [
    (r"^timestamp\s+with\s*time\s*zone\b|^timestamptz\b", "timestamptz", "time"),
    (r"^timestamp\b", "timestamp", "time"),
    (r"^smallint\b|^int2\b", "int2", None),
    (r"^bigint\b|^int8\b", "int8", None),
    (r"^integer\b|^int4\b|^int\b", "int4", None),
    (r"^boolean\b|^bool\b", "bool", None),
    (r"^character\s+varying\b|^varchar\b", "varchar", "varchar"),
    # char(n) maps to varchar: documented simplification (PG: bpchar).
    (r"^character\b|^char\b", "varchar", "varchar"),
    (r"^text\b|^clob\b", "text", None),
    (r"^date\b", "date", None),
    (r"^numeric\b|^decimal\b", "numeric", "numeric"),
    (r"^real\b|^float4\b", "float4", None),
    (r"^double\s+precision\b|^float8\b|^float\b", "float8", None),
    (r"^uuid\b", "uuid", None),
    (r"^jsonb\b", "jsonb", None),
    (r"^json\b", "json", None),
    (r"^bytea\b|^blob\b", "bytea", None),
    (r"^oid\b", "oid", None),
]


def _typname_and_typmod(decl: str | None) -> tuple[str, int]:
    """Map a SQLite declared type to (pg typname, pg atttypmod).

    typmod follows PostgreSQL's encoding: varchar(n) -> n + 4,
    timestamp(p) -> p, numeric(p, s) -> (p << 16) | s + 4, else -1.
    """
    d = re.sub(r"\s+", " ", (decl or "").strip().lower())
    if d.endswith("[]"):
        base, _ = _typname_and_typmod(d[:-2])
        return "_" + base, -1
    for pattern, typname, kind in _TYPE_RULES:
        if not re.match(pattern, d):
            continue
        if kind == "varchar":
            m = re.search(r"\(\s*(\d+)", d)
            return typname, int(m.group(1)) + 4 if m else -1
        if kind == "time":
            m = re.search(r"\(\s*(\d+)", d)
            return typname, int(m.group(1)) if m else -1
        if kind == "numeric":
            m = re.match(r"^[a-z]+\s*\(\s*(\d+)\s*(?:,\s*(\d+))?", d)
            if not m:
                return typname, -1
            p = int(m.group(1))
            s = int(m.group(2)) if m.group(2) else 0
            return typname, (p << 16) | s + 4
        return typname, -1
    return "text", -1


# oid -> (typname, is_array) for pgjdbc's TypeInfoCache queries. Base types
# live in pg_catalog (always on the search path); array types use PG's
# "_"-prefixed convention.
_TYPE_TABLE: dict[int, tuple[str, bool]] = {
    oid: (name, False) for name, oid in _TYPENAME_OID.items()
}
_TYPE_TABLE.update({oid: (name, True) for name, oid in _ARRAY_OID.items()})
_NAME_TABLE: dict[str, int] = {name: oid for oid, (name, _a) in
                               _TYPE_TABLE.items()}

# -- statement shape matching ---------------------------------------------------

_MATCHERS: list[tuple[str, re.Pattern]] = [
    # Flyway's bare-keyword catalog/schema probes (no parens, so SQLite
    # reads them as column references and fails).
    ("current_catalog",
     re.compile(r"^\s*select\s+current_catalog\s*;?\s*$", re.I)),
    ("current_schema_bare",
     re.compile(r"^\s*select\s+current_schema\s*;?\s*$", re.I)),
    ("current_user_bare",
     re.compile(r"^\s*select\s+(current_user|session_user|user)\s*;?\s*$",
                re.I)),
    # Hibernate's dialect init loads the PostgreSQL keyword registry via
    # pg_get_keywords() (a set-returning function) filtered by a hardcoded
    # array literal - none of it executable in SQLite.
    ("hibernate_keywords", re.compile(r"pg_get_keywords\s*\(", re.I)),
    ("advisory_try", re.compile(r"pg_try_advisory_lock\s*\(", re.I)),
    ("advisory_unlock", re.compile(r"pg_advisory_unlock\s*\(", re.I)),
    ("advisory_lock_from", re.compile(r"from\s+pg_advisory_lock\s*\(", re.I)),
    ("advisory_lock", re.compile(r"pg_advisory_lock\s*\(", re.I)),
    # Transaction-level variants (Flyway's migration lock): released at
    # COMMIT/ROLLBACK via release_xact_locks, as in PostgreSQL.
    ("advisory_xact_try", re.compile(r"pg_try_advisory_xact_lock\s*\(",
                                     re.I)),
    ("advisory_xact_lock", re.compile(r"pg_advisory_xact_lock\s*\(", re.I)),
    ("constraint_lookup",
     re.compile(r"pg_get_constraintdef\s*\(\s*con\.oid\s*\)\s*=\s*\?", re.I)),
    ("checks", re.compile(r"pg_get_constraintdef", re.I)),
    ("column_details", re.compile(r"pg_collation", re.I)),
    ("typeinfo_by_oid",
     re.compile(r"typinput\s*=\s*'pg_catalog\.array_in'::regproc", re.I)),
    ("typename_by_oid",
     re.compile(r"n\.nspname\s*=\s*ANY\s*\(\s*current_schemas\s*\(\s*true",
                re.I)),
    ("oid_by_typename_array", re.compile(r"t\.typarray", re.I)),
    ("oid_by_typename_simple",
     re.compile(r"array_upper\s*\(\s*current_schemas\s*\(\s*false", re.I)),
    ("oid_by_typename_complex",
     re.compile(r"where\s+t\.typname\s*=\s*\?\s+and\s*\(\s*n\.nspname", re.I)),
    ("later_schema", re.compile(r"current_schemas\s*\(\s*false", re.I)),
    # UC's refuseTakenNames query: the LEFT JOIN pg_index x shape is
    # distinctive (getTables' relkind CASE alone would collide).
    ("taken_names",
     re.compile(r"left\s+join\s+pg_index\s+x\s+on\s+x\.indexrelid", re.I)),
    ("constraint_keys", re.compile(r"connamespace", re.I)),
    # Alias markers tolerate pgjdbc 42.7.14's quoted aliases
    # (AS "TABLE_TYPE") as well as 42.7.4's bare ones (AS TABLE_TYPE).
    ("tables", re.compile(r"as\s+\"?table_type\"?", re.I)),
    ("columns", re.compile(r"pg_attrdef", re.I)),
    # getPrimaryKeys combines _pg_expandarray with indisprimary (42.7.4,
    # pg_index based) or contype = 'p' (42.7.14, pg_constraint based);
    # getIndexInfo uses _pg_expandarray alone.
    ("primary_keys",
     re.compile(r"(?s)(?:_pg_expandarray.*(?:indisprimary|contype\s*=\s*'p')"
                r"|(?:indisprimary|contype\s*=\s*'p').*_pg_expandarray)",
                re.I)),
    ("index_info", re.compile(r"as\s+\"?non_unique\"?", re.I)),
    ("imported_keys", re.compile(r"as\s+\"?pktable_cat\"?", re.I)),
    ("schemas", re.compile(r"as\s+\"?table_catalog\"?", re.I)),
    ("catalogs", re.compile(r"datallowconn", re.I)),
]


def match(sql: str) -> str | None:
    """Classify a statement as an intercepted shape, or None."""
    for kind, pattern in _MATCHERS:
        if pattern.search(sql):
            return kind
    return None


# -- catalog model ---------------------------------------------------------------

class _Col:
    __slots__ = ("name", "decl", "typname", "oid", "typmod", "attlen",
                 "notnull", "default", "pk_seq")

    def __init__(self, name, decl, typname, oid, typmod, attlen, notnull,
                 default, pk_seq):
        self.name = name
        self.decl = decl
        self.typname = typname
        self.oid = oid
        self.typmod = typmod
        self.attlen = attlen
        self.notnull = notnull
        self.default = default
        self.pk_seq = pk_seq


class _Table:
    __slots__ = ("name", "relkind", "cols", "ddl", "constraints")

    def __init__(self, name, relkind, cols, ddl, constraints):
        self.name = name
        self.relkind = relkind
        self.cols = cols
        self.ddl = ddl
        self.constraints = constraints

    def constraint(self, kind: str) -> Constraint | None:
        for c in self.constraints:
            if c.kind == kind:
                return c
        return None

    def col_typname(self, name: str) -> str:
        for c in self.cols:
            if c.name == name:
                return c.typname
        return ""


class _Index:
    __slots__ = ("name", "table", "unique", "origin", "cols", "pg_name")

    def __init__(self, name, table, unique, origin, cols):
        self.name = name
        self.table = table
        self.unique = unique
        self.origin = origin
        self.cols = cols
        self.pg_name = name


class _FK:
    __slots__ = ("table", "cols", "ref_table", "ref_cols", "on_update",
                 "on_delete", "name")

    def __init__(self, table, cols, ref_table, ref_cols, on_update,
                 on_delete, name):
        self.table = table
        self.cols = cols
        self.ref_table = ref_table
        self.ref_cols = ref_cols
        self.on_update = on_update
        self.on_delete = on_delete
        self.name = name


class _Model:
    __slots__ = ("tables", "indexes", "fks")

    def __init__(self, tables, indexes, fks):
        self.tables = tables
        self.indexes = indexes
        self.fks = fks


def _q(name: str) -> str:
    return quote_ident(name)


def _build_model(conn) -> _Model:
    """Build the catalog model from sqlite_master + PRAGMAs on conn."""
    tables: dict[str, _Table] = {}
    for name, typ, sql in conn.execute(
            "SELECT name, type, sql FROM main.sqlite_master "
            "WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%' "
            "ORDER BY name"):
        ddl = sql or ""
        cols = []
        for _cid, cname, decl, notnull, dflt, pk in conn.execute(
                f"PRAGMA main.table_info({_q(name)})"):
            typname, typmod = _typname_and_typmod(decl)
            cols.append(_Col(
                cname, decl or "", typname,
                _TYPENAME_OID.get(typname, 25), typmod,
                _ATTLEN.get(typname, -1),
                bool(notnull) or bool(pk), dflt, pk))
        tables[name] = _Table(name, "v" if typ == "view" else "r", cols, ddl,
                              parse_constraints(ddl, name))

    indexes: list[_Index] = []
    for tname, tbl in tables.items():
        if tbl.relkind != "r":
            continue
        for row in conn.execute(f"PRAGMA main.index_list({_q(tname)})"):
            _seq, iname, unique, origin, _partial = row
            cols = [r[2] for r in conn.execute(
                f"PRAGMA main.index_info({_q(iname)})")]
            indexes.append(_Index(iname, tname, bool(unique), origin, cols))
    for ix in indexes:
        ix.pg_name = _index_pg_name(ix, tables[ix.table])

    fks: list[_FK] = []
    for tname, tbl in tables.items():
        groups: dict[int, dict] = {}
        for row in conn.execute(f"PRAGMA main.foreign_key_list({_q(tname)})"):
            fid, _seq, ref_table, from_col, to_col, on_up, on_del, _m = row
            g = groups.setdefault(fid, {
                "cols": [], "ref_cols": [], "ref_table": ref_table,
                "on_update": on_up, "on_delete": on_del})
            g["cols"].append(from_col)
            g["ref_cols"].append(to_col)
        for _fid, g in sorted(groups.items()):
            ref_cols = [c for c in g["ref_cols"] if c]
            if not ref_cols:
                # REFERENCES without a column list targets the parent PK.
                parent = tables.get(g["ref_table"])
                if parent is not None:
                    ref_cols = [c.name for c in parent.cols if c.pk_seq]
            name = _fk_pg_name(tname, g["cols"], g["ref_table"], tbl)
            fks.append(_FK(tname, g["cols"], g["ref_table"], ref_cols,
                           g["on_update"], g["on_delete"], name))
    return _Model(tables, indexes, fks)


def _index_pg_name(ix: _Index, table: _Table) -> str:
    """The name PostgreSQL would report for a SQLite index."""
    if ix.origin == "pk":
        con = table.constraint("pk")
        return con.name if con else f"{table.name}_pkey"
    if ix.origin == "u":
        for con in table.constraints:
            if con.kind == "unique" and con.columns == ix.cols:
                return con.name
        cols = [c for c in ix.cols if c]
        suffix = cols[0] if cols else ""
        return f"{table.name}_{suffix}_key" if suffix else f"{table.name}_key"
    return ix.name


def _fk_pg_name(table: str, cols: list[str], ref_table: str,
                tbl: _Table) -> str:
    for con in tbl.constraints:
        if (con.kind == "fk" and con.columns == cols
                and con.ref_table == ref_table):
            return con.name
    suffix = cols[0] if cols else ""
    return f"{table}_{suffix}_fkey" if suffix else f"{table}_fkey"


def _pk_name(table: _Table) -> str:
    con = table.constraint("pk")
    return con.name if con else f"{table.name}_pkey"


# -- pattern extraction -----------------------------------------------------------
#
# pgjdbc 42.7.4 embeds patterns as escaped literals; 42.7.14 binds them
# as parameters (LIKE ? / = ?) in SQL text order. This extractor walks
# the pattern predicates in order and resolves either form, consuming
# params sequentially for the '?' form.

_PATTERN_RE = re.compile(
    r"(n\.nspname|pkn\.nspname|fkn\.nspname|c\.relname|ct\.relname"
    r"|pkc\.relname|fkc\.relname|attname|nspname)"
    r"\s*(LIKE|=)\s*(\?|'(?:[^']|'')*')", re.I)


def _extract_patterns(sql: str, params: list) -> dict[str, tuple[str, object]]:
    """Map column expression -> (op, value) for the pattern predicates.

    Later occurrences of the same column overwrite earlier ones (each
    metadata query filters each column at most once).
    """
    out: dict[str, tuple[str, object]] = {}
    pi = 0
    for m in _PATTERN_RE.finditer(sql):
        col = m.group(1).lower()
        op = m.group(2).upper()
        raw = m.group(3)
        if raw == "?":
            value = params[pi] if pi < len(params) else None
            pi += 1
        else:
            value = raw[1:-1].replace("''", "'")
        out[col] = (op, value)
    return out


def _like_regex(pattern: str) -> re.Pattern:
    """PostgreSQL LIKE pattern -> anchored regex (case-sensitive)."""
    out: list[str] = []
    i = 0
    while i < len(pattern):
        ch = pattern[i]
        if ch == "\\" and i + 1 < len(pattern):
            out.append(re.escape(pattern[i + 1]))
            i += 2
            continue
        if ch == "%":
            out.append(".*")
        elif ch == "_":
            out.append(".")
        else:
            out.append(re.escape(ch))
        i += 1
    return re.compile("^(?:" + "".join(out) + ")$", re.S)


def _like(pattern: str | None, value: str) -> bool:
    return pattern is None or bool(_like_regex(pattern).match(value))


# -- advisory locks (process-local, like PostgreSQL's shared memory) -------------

class _AdvisoryLocks:
    """Session-level advisory locks keyed by (key, holder identity).

    PostgreSQL's advisory locks live in server shared memory and are
    released when the session ends; this registry mirrors that inside the
    ephemeral process. Cross-process coordination is a documented gap
    (docs/unity-catalog-pgwire.md) - blobsql's write lease still
    serializes concurrent writers at commit time.
    """

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._held: dict[int, list] = {}  # key -> [owner object, count]
        # Transaction-level locks: key -> [owner, count]; released at
        # transaction end (release_xact_locks), like PostgreSQL.
        self._xact_held: dict[int, list] = {}

    def try_lock(self, key: int, holder) -> bool:
        with self._cond:
            entry = self._held.get(key)
            if entry is None:
                self._held[key] = [holder, 1]
                return True
            if entry[0] is holder:
                entry[1] += 1
                return True
            return False

    def lock(self, key: int, holder) -> None:
        with self._cond:
            while True:
                entry = self._held.get(key)
                if entry is None:
                    self._held[key] = [holder, 1]
                    return
                if entry[0] is holder:
                    entry[1] += 1
                    return
                self._cond.wait()

    def unlock(self, key: int, holder) -> bool:
        with self._cond:
            entry = self._held.get(key)
            if entry is None or entry[0] is not holder:
                return False
            entry[1] -= 1
            if entry[1] <= 0:
                del self._held[key]
            self._cond.notify_all()
            return True

    def try_xact_lock(self, key: int, holder) -> bool:
        with self._cond:
            entry = self._xact_held.get(key)
            if entry is None:
                self._xact_held[key] = [holder, 1]
                return True
            if entry[0] is holder:
                entry[1] += 1
                return True
            return False

    def xact_lock(self, key: int, holder) -> None:
        with self._cond:
            while True:
                entry = self._xact_held.get(key)
                if entry is None:
                    self._xact_held[key] = [holder, 1]
                    return
                if entry[0] is holder:
                    entry[1] += 1
                    return
                self._cond.wait()

    def release_xact_locks(self, holder) -> None:
        """Drop every transaction-level lock held by holder (COMMIT /
        ROLLBACK / connection end), as PostgreSQL does."""
        with self._cond:
            for key in [k for k, v in self._xact_held.items()
                        if v[0] is holder]:
                del self._xact_held[key]
            self._cond.notify_all()

    def release_session_locks(self, holder) -> None:
        """Drop every session-level lock held by holder (connection
        end), as PostgreSQL does at session end."""
        with self._cond:
            for key in [k for k, v in self._held.items()
                        if v[0] is holder]:
                del self._held[key]
            self._cond.notify_all()


_LOCKS = _AdvisoryLocks()


def _lock_key(sql: str) -> int:
    m = re.search(r"advisory_(?:xact_)?(?:un)?lock\s*\(\s*(-?\d+)", sql, re.I)
    return int(m.group(1)) if m else 0


def release_xact_locks(holder) -> None:
    """Release the holder's transaction-level advisory locks; called by
    the serve layer at COMMIT/ROLLBACK."""
    _LOCKS.release_xact_locks(holder)


def release_session_locks(holder) -> None:
    """Release the holder's session-level advisory locks; called by the
    serve layer when the connection closes."""
    _LOCKS.release_session_locks(holder)


# -- answers -----------------------------------------------------------------------

_RULE_MAP = {
    "CASCADE": 0, "RESTRICT": 1, "SET NULL": 2, "NO ACTION": 3,
    "SET DEFAULT": 4,
}


def answer(kind: str, conn, sql: str, params: list, catalog: str, holder
           ) -> tuple[list[str], list[tuple], list[int | None]]:
    """Answer an intercepted statement: (columns, rows, column OIDs)."""
    if kind.startswith("advisory"):
        return _answer_advisory(kind, sql, holder)
    if kind == "current_catalog":
        return (["current_catalog"], [(catalog,)], [25])
    if kind == "current_schema_bare":
        return (["current_schema"], [("public",)], [25])
    if kind == "current_user_bare":
        # Flyway's user probe; the holder is the wire ConnectionState.
        user = getattr(holder, "user", None) or "postgres"
        return (["current_user"], [(user,)], [25])
    if kind == "hibernate_keywords":
        return _answer_keywords(sql)
    model = _build_model(conn)
    if kind == "tables":
        return _answer_tables(model, sql, params, catalog)
    if kind == "columns":
        return _answer_columns(model, sql, params)
    if kind == "primary_keys":
        return _answer_primary_keys(model, sql, params, catalog)
    if kind == "index_info":
        return _answer_index_info(model, sql, params, catalog)
    if kind == "imported_keys":
        return _answer_imported_keys(model, sql, params, catalog)
    if kind == "schemas":
        return _answer_schemas(sql, params, catalog)
    if kind == "catalogs":
        return (["TABLE_CAT"], [(catalog,)], [25])
    if kind == "checks":
        return _answer_checks(model)
    if kind == "column_details":
        return (["relname", "attname", "?column?", "collname"], [],
                [25, 25, 25, 25])
    if kind == "later_schema":
        return (["nspname"], [], [25])
    if kind == "constraint_keys":
        return _answer_constraint_keys(model)
    if kind == "taken_names":
        return _answer_taken_names(model)
    if kind == "constraint_lookup":
        return _answer_constraint_lookup(model, params)
    if kind == "typeinfo_by_oid":
        return _answer_typeinfo_by_oid(params)
    if kind == "typename_by_oid":
        return _answer_typename_by_oid(params)
    if kind == "oid_by_typename_array":
        return _answer_oid_by_typename_array(params)
    if kind in ("oid_by_typename_simple", "oid_by_typename_complex"):
        return _answer_oid_by_typename(params)
    raise ValueError(f"unknown jdbcmeta kind: {kind}")


def _answer_advisory(kind: str, sql: str, holder):
    key = _lock_key(sql)
    if kind == "advisory_try":
        ok = _LOCKS.try_lock(key, holder)
        return (["pg_try_advisory_lock"], [(ok,)], [16])
    if kind == "advisory_unlock":
        ok = _LOCKS.unlock(key, holder)
        return (["pg_advisory_unlock"], [(ok,)], [16])
    if kind == "advisory_xact_try":
        ok = _LOCKS.try_xact_lock(key, holder)
        return (["pg_try_advisory_xact_lock"], [(ok,)], [16])
    if kind == "advisory_xact_lock":
        _LOCKS.xact_lock(key, holder)
        return (["pg_advisory_xact_lock"], [(None,)], [25])
    if kind == "advisory_lock_from":
        _LOCKS.lock(key, holder)
        return (["?column?"], [(True,)], [16])
    _LOCKS.lock(key, holder)
    return (["pg_advisory_lock"], [(None,)], [25])


def _answer_keywords(sql: str):
    """Hibernate's dialect init: `select string_agg(word, ',') from
    pg_catalog.pg_get_keywords() where word <> ALL ('{...}')`.

    PostgreSQL would return the pg_get_keywords() words NOT in the
    literal; we answer with the literal's own word list instead - a
    superset of the real result, so Hibernate's auto-quote registry only
    grows (quoting a non-keyword identifier is harmless, missing a
    keyword is not)."""
    m = re.search(r"ALL\s*\(\s*'\s*\{(.*?)\}'\s*\)", sql, re.I | re.S)
    words = [w.strip() for w in m.group(1).split(",")] if m else []
    words = [w for w in words if w]
    return (["string_agg"], [(",".join(words),)], [25])


def _pat(patterns: dict, col: str) -> tuple[str, object] | None:
    """The (op, value) captured for a column expression, if present."""
    return patterns.get(col)


def _answer_tables(model: _Model, sql: str, params: list, catalog: str):
    patterns = _extract_patterns(sql, params)
    schema = _pat(patterns, "n.nspname")
    table = _pat(patterns, "c.relname")
    schema_pat = schema[1] if schema and schema[0] == "LIKE" else None
    table_pat = table[1] if table and table[0] == "LIKE" else None
    relkinds: set[str] | None = None
    m = re.search(r"and\s*\(false", sql, re.I)
    if m:
        segment = sql[m.start():]
        relkinds = set(re.findall(r"c\.relkind\s*=\s*'([^']+)'", segment,
                                  re.I))
        for group in re.findall(r"c\.relkind\s+in\s*\(([^)]*)\)", segment,
                                re.I):
            relkinds.update(x.strip().strip("'") for x in group.split(","))
    rows = []
    for t in model.tables.values():
        if not _like(schema_pat, "public"):
            continue
        if not _like(table_pat, t.name):
            continue
        if relkinds is not None and t.relkind not in relkinds:
            continue
        ttype = "VIEW" if t.relkind == "v" else "TABLE"
        rows.append((catalog, "public", t.name, ttype, None,
                     "", "", "", "", ""))
    rows.sort(key=lambda r: (r[3], r[1], r[2]))
    columns = ["TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE",
               "REMARKS", "TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME",
               "SELF_REFERENCING_COL_NAME", "REF_GENERATION"]
    return columns, rows, [25] * len(columns)


def _answer_columns(model: _Model, sql: str, params: list):
    patterns = _extract_patterns(sql, params)
    schema = _pat(patterns, "n.nspname")
    table = _pat(patterns, "c.relname")
    column = _pat(patterns, "attname")
    schema_pat = schema[1] if schema and schema[0] == "LIKE" else None
    table_pat = table[1] if table and table[0] == "LIKE" else None
    col_pat = column[1] if column and column[0] == "LIKE" else None
    rows = []
    for t in model.tables.values():
        if not _like(schema_pat, "public") or not _like(table_pat, t.name):
            continue
        for pos, c in enumerate(t.cols, start=1):
            if not _like(col_pat, c.name):
                continue
            rows.append(("public", t.name, c.name, c.oid, c.notnull,
                         c.typmod, c.attlen, -1, pos, None, None,
                         c.default, None, 0, "b"))
    rows.sort(key=lambda r: (r[0], r[1], r[8]))
    columns = ["nspname", "relname", "attname", "atttypid", "attnotnull",
               "atttypmod", "attlen", "typtypmod", "attnum", "attidentity",
               "attgenerated", "adsrc", "description", "typbasetype",
               "typtype"]
    oids = [25, 25, 25, 20, 16, 23, 23, 23, 23, 25, 25, 25, 25, 20, 25]
    return columns, rows, oids


def _answer_primary_keys(model: _Model, sql: str, params: list,
                         catalog: str):
    patterns = _extract_patterns(sql, params)
    schema = _pat(patterns, "n.nspname")
    table = _pat(patterns, "ct.relname")
    schema_val = schema[1] if schema else None
    table_val = table[1] if table else None
    rows = []
    for t in model.tables.values():
        if schema_val and schema_val != "public":
            continue
        if table_val and t.name != table_val:
            continue
        pk_cols = sorted((c for c in t.cols if c.pk_seq),
                         key=lambda c: c.pk_seq)
        if not pk_cols:
            continue
        name = _pk_name(t)
        for c in pk_cols:
            rows.append((catalog, "public", t.name, c.name, c.pk_seq, name))
    rows.sort(key=lambda r: (r[2], r[5], r[4]))
    return (["TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME",
             "KEY_SEQ", "PK_NAME"], rows, [25, 25, 25, 25, 23, 25])


def _answer_index_info(model: _Model, sql: str, params: list,
                       catalog: str):
    patterns = _extract_patterns(sql, params)
    schema = _pat(patterns, "n.nspname")
    table = _pat(patterns, "ct.relname")
    schema_val = schema[1] if schema else None
    table_val = table[1] if table else None
    unique_only = bool(re.search(r"and\s+i\.indisunique\b", sql, re.I))
    rows = []
    for ix in model.indexes:
        if schema_val and schema_val != "public":
            continue
        if table_val and ix.table != table_val:
            continue
        if unique_only and not ix.unique:
            continue
        for pos, col in enumerate(ix.cols, start=1):
            rows.append((catalog, "public", ix.table, not ix.unique, None,
                         ix.pg_name, 3, pos, col, "A", 0, 0, None, None))
    rows.sort(key=lambda r: (r[3], r[6], r[5], r[7]))
    # 14 columns: pgjdbc 42.7.14 added REMARKS; 42.7.4 readers ignore it.
    columns = ["TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "NON_UNIQUE",
               "INDEX_QUALIFIER", "INDEX_NAME", "TYPE", "ORDINAL_POSITION",
               "COLUMN_NAME", "ASC_OR_DESC", "CARDINALITY", "PAGES",
               "FILTER_CONDITION", "REMARKS"]
    oids = [25, 25, 25, 16, 25, 25, 23, 23, 25, 25, 20, 23, 25, 25]
    return columns, rows, oids


def _answer_imported_keys(model: _Model, sql: str, params: list,
                          catalog: str):
    patterns = _extract_patterns(sql, params)
    pk_schema = _pat(patterns, "pkn.nspname")
    fk_schema = _pat(patterns, "fkn.nspname")
    pk_table = _pat(patterns, "pkc.relname")
    fk_table = _pat(patterns, "fkc.relname")
    pk_schema_val = pk_schema[1] if pk_schema else None
    fk_schema_val = fk_schema[1] if fk_schema else None
    pk_table_val = pk_table[1] if pk_table else None
    fk_table_val = fk_table[1] if fk_table else None
    rows = []
    for fk in model.fks:
        if pk_schema_val and pk_schema_val != "public":
            continue
        if fk_schema_val and fk_schema_val != "public":
            continue
        if fk_table_val and fk.table != fk_table_val:
            continue
        if pk_table_val and fk.ref_table != pk_table_val:
            continue
        parent = model.tables.get(fk.ref_table)
        pk_name = _pk_name(parent) if parent else f"{fk.ref_table}_pkey"
        for i, col in enumerate(fk.cols, start=1):
            ref_col = fk.ref_cols[i - 1] if i - 1 < len(fk.ref_cols) else None
            rows.append((catalog, "public", fk.ref_table, ref_col, catalog,
                         "public", fk.table, col, i,
                         _RULE_MAP.get(fk.on_update.upper(), 3),
                         _RULE_MAP.get(fk.on_delete.upper(), 3),
                         fk.name, pk_name, 7))
    if pk_table_val:
        rows.sort(key=lambda r: (r[5], r[6], r[11], r[8]))
    else:
        rows.sort(key=lambda r: (r[1], r[2], r[11], r[8]))
    columns = ["PKTABLE_CAT", "PKTABLE_SCHEM", "PKTABLE_NAME",
               "PKCOLUMN_NAME", "FKTABLE_CAT", "FKTABLE_SCHEM",
               "FKTABLE_NAME", "FKCOLUMN_NAME", "KEY_SEQ", "UPDATE_RULE",
               "DELETE_RULE", "FK_NAME", "PK_NAME", "DEFERRABILITY"]
    oids = [25, 25, 25, 25, 25, 25, 25, 25, 23, 23, 23, 25, 25, 23]
    return columns, rows, oids


def _answer_schemas(sql: str, params: list, catalog: str):
    patterns = _extract_patterns(sql, params)
    schema = _pat(patterns, "nspname")
    pattern = schema[1] if schema and schema[0] == "LIKE" else None
    rows = [("public", catalog)] if _like(pattern, "public") else []
    return (["TABLE_SCHEM", "TABLE_CATALOG"], rows, [25, 25])


def _check_rows(model: _Model) -> list[tuple]:
    rows = []
    for t in model.tables.values():
        for con in t.constraints:
            if con.kind != "check":
                continue
            m = re.match(r"\s*(\"[^\"]+\"|[A-Za-z_][\w$]*)", con.clause)
            col = m.group(1).strip('"') if m else ""
            rows.append((t.name, constraintdef(con.clause,
                                               t.col_typname(col))))
    return rows


def _answer_checks(model: _Model):
    return (["relname", "pg_get_constraintdef"], _check_rows(model),
            [25, 25])


def _answer_constraint_keys(model: _Model):
    rows = []
    for t in model.tables.values():
        for con in t.constraints:
            rows.append((t.name, con.name))
    return (["relname", "conname"], rows, [25, 25])


def _answer_taken_names(model: _Model):
    rows = []
    for t in model.tables.values():
        holder = "view" if t.relkind == "v" else "table"
        rows.append((holder, t.name, None))
    for ix in model.indexes:
        rows.append(("index", ix.pg_name, ix.table))
    return (["holder", "name", "table"], rows, [25, 25, 25])


def _answer_constraint_lookup(model: _Model, params: list):
    table = str(params[0]) if params else ""
    expected = str(params[1]) if len(params) > 1 else ""
    rows = []
    t = model.tables.get(table)
    if t is not None:
        for con in t.constraints:
            if con.kind != "check":
                continue
            m = re.match(r"\s*(\"[^\"]+\"|[A-Za-z_][\w$]*)", con.clause)
            col = m.group(1).strip('"') if m else ""
            if constraintdef(con.clause, t.col_typname(col)) == expected:
                rows.append((con.name,))
    return (["conname"], rows, [25])


def _answer_typeinfo_by_oid(params: list):
    columns = ["is_array", "typtype", "typname", "oid"]
    oids = [16, 25, 25, 20]
    if params:
        try:
            oid = int(params[0])
        except (TypeError, ValueError):
            return columns, [], oids
        info = _TYPE_TABLE.get(oid)
        rows = [(info[1], "b", info[0], oid)] if info else []
        return columns, rows, oids
    rows = [(is_arr, "b", name, oid)
            for oid, (name, is_arr) in sorted(_TYPE_TABLE.items())]
    return columns, rows, oids


def _answer_typename_by_oid(params: list):
    columns = ["on_path", "nspname", "typname"]
    if not params:
        return columns, [], [16, 25, 25]
    try:
        oid = int(params[0])
    except (TypeError, ValueError):
        return columns, [], [16, 25, 25]
    info = _TYPE_TABLE.get(oid)
    if info is None:
        return columns, [], [16, 25, 25]
    # public and pg_catalog are both on the search path, so on_path is true.
    return columns, [(True, "pg_catalog", info[0])], [16, 25, 25]


def _answer_oid_by_typename(params: list):
    columns = ["oid", "typname"]
    if not params:
        return columns, [], [20, 25]
    name = str(params[0]).lower()
    oid = _NAME_TABLE.get(name)
    if oid is None:
        return columns, [], [20, 25]
    return columns, [(oid, name)], [20, 25]


def _answer_oid_by_typename_array(params: list):
    columns = ["typarray", "typname"]
    if not params:
        return columns, [], [20, 25]
    element = str(params[0]).lower()
    if element not in _TYPENAME_OID:
        return columns, [], [20, 25]
    array_name = "_" + element
    oid = _ARRAY_OID.get(array_name)
    if oid is None:
        return columns, [], [20, 25]
    return columns, [(oid, array_name)], [20, 25]
