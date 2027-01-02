"""Wire-protocol frontends for blobsql.

A frontend serves blobsql databases over a network wire protocol so standard
clients can connect. Frontends are strictly additive: the SQLite CLI and
Python API are unchanged, and every write still goes through the normal
serverless writer path (lease -> local SQLite -> block upload -> atomic
manifest CAS on the object store; with ``wal=True`` writes instead append
WAL entries - no lease, no CAS - that a serverless applier folds in later).
Durability therefore stays entirely a
property of the storage backend - a frontend process holds no authoritative
state, so it can be killed at any moment without losing committed data.

The core is dialect-agnostic so further frontends (MongoDB wire protocol,
...) can be added without touching the execution engine:

* :class:`Backend` maps a client-visible database name to a blobsql
  database (through an :class:`InstanceRouter`), holds the auth
  configuration, and executes SQL through the existing reader/writer
  paths. Every frontend shares one Backend.
* :class:`ConnectionState` is the per-connection transaction context
  shared by the simple and extended protocol paths.
* :class:`Server` is a generic threaded TCP server. A frontend only
  supplies a handler class ``handler(sock, backend)`` with a ``run()``
  method implementing its handshake and message loop.

Routing topologies (instance model: an instance is its own container,
a branch is a database within the instance container):

* single-container mode (legacy): one container; the client-visible
  database name is the blobsql database name inside it.
* instance mode: ``instance`` routes to the container's ``main``
  database and ``instance/branch`` to the ``branch`` database. Branches
  are forked with :meth:`Container.copy_database` (copy-on-write, blocks
  shared within the container); there is no cross-instance branching.

Auth modes: trust, cleartext password, MD5, and SCRAM-SHA-256. The user
configuration is ephemeral startup config injected by the operator (the
control plane) - the server holds no authoritative state, so it can be
killed and relaunched with the same config at any moment.

Current frontends:

* :mod:`blobsql.serve.pgwire` - PostgreSQL wire protocol v3 (simple and
  extended query protocols, explicit transactions, COPY FROM STDIN).
"""

from __future__ import annotations

import hmac
import os
import re
import socket
import sqlite3
import threading
import time
import traceback
import uuid as _uuid
from dataclasses import dataclass, field

from ..backends import StorageError, store_from_uri
from ..engine import (Container, DEFAULT_LEASE_TTL, LeaseError,
                      ManifestError, WriteConflict,
                      open_container)
from ..reader import Reader
from ..writer import WalSnapshotStale, WriteSession
from .scram import ScramVerifier, parse_verifier, verifier_from_password

# Statements whose first keyword is one of these run on the read path (no
# lease, snapshot cache). Everything else runs on the write path. WITH is
# treated as read: writable CTEs (WITH ... INSERT/UPDATE/DELETE) are not
# supported by the frontends yet and fail on the read-only connection with
# a clear error rather than silently taking a write lease.
READ_KEYWORDS = {"SELECT", "WITH", "EXPLAIN", "VALUES"}

TX_BEGIN = {"BEGIN", "START"}
TX_COMMIT = {"COMMIT", "END"}
TX_KEYWORDS = TX_BEGIN | TX_COMMIT | {"ROLLBACK", "SAVEPOINT", "RELEASE"}
# Keywords that route a simple-protocol batch to per-statement dispatch.
# SET/SHOW/RESET are included so the synchronous_commit GUC is handled by
# the backend (not passed to SQLite) on both the simple and extended paths.
DISPATCH_KEYWORDS = TX_KEYWORDS | {"DISCARD", "SET", "SHOW", "RESET"}

# Explicit-transaction sessions may hold the write lease for a whole
# BEGIN..COMMIT span, so they get a generous TTL instead of contention
# handling (defaults lean single-writer; competitors wait on the lease up
# to lease_wait, then fail with 55P03).
TX_LEASE_TTL = 3600.0


class ServeError(Exception):
    """Base class for errors carrying a PostgreSQL SQLSTATE code."""

    sqlstate = "XX000"


class UnsupportedStatement(ServeError):
    sqlstate = "0A000"


class InvalidParameterValue(ServeError):
    sqlstate = "22023"


class InvalidStatementSyntax(ServeError):
    sqlstate = "42601"


class InvalidTextRepresentation(ServeError):
    sqlstate = "22P02"


class InvalidBinaryRepresentation(ServeError):
    sqlstate = "22P03"


class UnknownDatabase(ServeError):
    sqlstate = "3D000"


class TransactionAborted(ServeError):
    """Statement inside a failed transaction."""

    sqlstate = "25P02"


class TransactionRollback(ServeError):
    """COMMIT lost a concurrent-update race and the transaction could not
    be replayed on a fresh snapshot (non-replayable content or replay
    exhaustion)."""

    sqlstate = "40001"


class DuplicateTransaction(ServeError):
    sqlstate = "25001"


class NoTransaction(ServeError):
    sqlstate = "25P01"


class UndefinedTable(ServeError):
    sqlstate = "42P01"


class BadCopyFormat(ServeError):
    sqlstate = "22P04"


class InsufficientPrivilege(ServeError):
    """CONNECT grant denial (authorize hook)."""

    sqlstate = "42501"


@dataclass
class Result:
    """One statement's outcome, in dialect-agnostic form.

    columns: column names (empty for statements returning no rows).
    rows: result rows as Python values (sqlite3 types).
    col_oids: per-column PostgreSQL type OIDs derived from the source
        columns' declared types (best-effort; None where the statement
        shape is not resolvable, so the frontend falls back to value
        inference for that column).
    tag: command tag, e.g. "SELECT 3" / "INSERT 0 1" / "CREATE TABLE".
    rowcount: sqlite3 cursor rowcount (-1 when not applicable).
    keyword: first keyword of the statement, uppercased.
    """

    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    col_oids: list[int | None] = field(default_factory=list)
    tag: str = ""
    rowcount: int = -1
    keyword: str = ""


def _strip_leading_comments(sql: str) -> str:
    s = sql.lstrip()
    while True:
        if s.startswith("--"):
            nl = s.find("\n")
            s = s[nl + 1:].lstrip() if nl >= 0 else ""
        elif s.startswith("/*"):
            end = s.find("*/")
            s = s[end + 2:].lstrip() if end >= 0 else ""
        else:
            return s


def lead_words(sql: str, n: int = 2) -> list[str]:
    """First n alphabetic words of a statement, uppercased (comments skipped)."""
    words = re.findall(r"[A-Za-z_]+", _strip_leading_comments(sql))
    return [w.upper() for w in words[:n]]


def first_keyword(sql: str) -> str:
    words = lead_words(sql, 1)
    return words[0] if words else ""


# -- synchronous_commit GUC (per-request consistency through the wire) ---------
#
# PostgreSQL spelling and semantics; mapped to blobsql write-path consistency
# levels (see docs/write-path-consistency.md):
#   off / local      -> "eventual": ack after the WAL append PUT (WAL mode)
#                       or after the manifest CAS without read-back (Phase 1)
#   on / remote_write -> "strong": read-back verification of the durable
#                       write (the default)
#   remote_apply     -> "folded" (WAL mode): ack only after the entry is
#                       folded into the manifest; in Phase 1 every commit is
#                       already a manifest CAS, so this maps to "strong".
_SYNCHRONOUS_COMMIT_VALUES = {"off", "local", "on", "remote_write",
                              "remote_apply"}
# GUC names are matched multi-word ("TRANSACTION ISOLATION LEVEL"), with
# internal whitespace normalized and case folded.
_SET_GUC_RE = re.compile(
    r"^\s*SET\s+(?:(SESSION|LOCAL)\s+)?(.+?)\s*(?:=|TO)\s*(.+?)\s*;?\s*$",
    re.I | re.S)
_SHOW_GUC_RE = re.compile(r"^\s*SHOW\s+(.+?)\s*;?\s*$", re.I | re.S)
_RESET_GUC_RE = re.compile(r"^\s*RESET\s+(.+?)\s*;?\s*$", re.I | re.S)
# pgjdbc's setTransactionIsolation issues this shape; blobsql is always
# read committed, so it is accepted as a no-op.
_SET_TX_CHAR_RE = re.compile(
    r"^\s*SET\s+(?:SESSION\s+)?CHARACTERISTICS\s+AS\s+TRANSACTION\b",
    re.I | re.S)
# Flyway's user probe: SET ROLE 'name' / SET SESSION AUTHORIZATION 'name'
# (and RESET ROLE). Trust auth has no roles; accepted as no-ops.
_SET_ROLE_RE = re.compile(
    r"^\s*SET\s+(?:(?:SESSION|LOCAL)\s+)?(?:ROLE|SESSION\s+AUTHORIZATION)\b",
    re.I | re.S)

# SHOW answers for GUCs blobsql does not track but JDBC clients read.
# synchronous_commit is handled separately (it drives write consistency).
_SHOW_FIXED_GUCS = {
    "transaction isolation level": "read committed",
    "transaction_isolation": "read committed",
    "time zone": "UTC",
    "timezone": "UTC",
    "server_version": "16.0",
    "standard_conforming_strings": "on",
    "client_encoding": "UTF8",
    "search_path": "public",
}

# SET/RESET accepted as documented no-ops: benign session GUCs that
# JDBC pools set defensively. lock_timeout is handled separately (it
# maps to the write-lease wait, so it is enforced, not ignored);
# statement_timeout stays refused - silently not cancelling a long
# query would mislead.
_SET_IGNORED_GUCS = {"application_name", "extra_float_digits",
                     "search_path", "time zone", "timezone",
                     "client_encoding", "standard_conforming_strings"}


def _guc_name(raw: str) -> str:
    """Normalize a GUC name: collapse whitespace, lowercase."""
    return " ".join(raw.split()).lower()


_LOCK_TIMEOUT_UNITS = {"ms": 0.001, "s": 1.0, "min": 60.0,
                       "h": 3600.0, "d": 86400.0}


def _parse_lock_timeout(raw: str) -> float:
    """Parse a PostgreSQL lock_timeout value to seconds.

    Accepts the unit suffixes ms/s/min/h/d; a bare number is
    milliseconds, as in PostgreSQL. Returns 0.0 for "0" (disabled).
    Raises InvalidParameterValue on anything else.
    """
    s = raw.strip().strip("'").strip('"').strip().lower()
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(ms|s|min|h|d)?", s)
    if not m:
        raise InvalidParameterValue(
            f"invalid value for parameter \"lock_timeout\": "
            f"\"{raw.strip()}\"")
    return float(m.group(1)) * _LOCK_TIMEOUT_UNITS[m.group(2) or "ms"]


def _format_lock_timeout(seconds: float) -> str:
    """Format seconds the way PostgreSQL displays lock_timeout."""
    if seconds <= 0:
        return "0"
    if seconds == int(seconds):
        return f"{int(seconds)}s"
    ms = seconds * 1000
    if ms == int(ms):
        return f"{int(ms)}ms"
    return f"{seconds}s"


def _guc_to_consistency(value: str, wal: bool) -> str:
    """Map a synchronous_commit GUC value to a WriteSession consistency."""
    if wal:
        if value == "remote_apply":
            return "folded"
        if value in ("on", "remote_write"):
            return "strong"
        return "eventual"  # off, local
    # Phase 1: every commit is already a manifest CAS (folded by
    # construction); the levels only control the read-back wait.
    if value in ("on", "remote_write", "remote_apply"):
        return "strong"
    return "eventual"


def split_statements(sql: str) -> list[str]:
    """Split a SQL string into complete statements.

    Quote-aware: a semicolon inside a string literal or comment does not
    split (sqlite3.complete_statement parses the accumulating buffer).
    """
    statements: list[str] = []
    buf = ""
    for ch in sql:
        buf += ch
        if ch == ";" and sqlite3.complete_statement(buf):
            statements.append(buf)
            buf = ""
    if buf.strip():
        statements.append(buf)
    return [s for s in statements if s.strip().strip(";").strip()]


_COPY_FROM_STDIN = re.compile(
    r'^\s*COPY\s+((?:"[^"]+"|[A-Za-z_][\w$]*)'
    r'(?:\s*\.\s*(?:"[^"]+"|[A-Za-z_][\w$]*))*)'
    r'(?:\s*\(([^)]*)\))?\s+FROM\s+STDIN\b'
    r'(?:\s*(?:WITH\s*)?\(\s*FORMAT\s+(\w+)\s*\))?',
    re.I | re.S)


def parse_copy_from_stdin(sql: str) -> tuple[str, list[str] | None, str] | None:
    """If sql is a COPY <table> [(cols)] FROM STDIN [(FORMAT f)], return
    (table, cols, fmt) with fmt "text" or "binary".

    Schema-qualified names keep only the table part if the schema is
    "public"; other schemas are rejected (schema mapping is a later phase).
    Returns None if the statement is not a COPY FROM STDIN.
    """
    m = _COPY_FROM_STDIN.match(_strip_leading_comments(sql))
    if not m:
        return None
    parts = _qualified_parts(m.group(1))
    if not parts:
        raise UnsupportedStatement(f"invalid COPY target: {m.group(1)!r}")
    if len(parts) > 2 or (len(parts) == 2 and parts[0].lower() != "public"):
        raise UnsupportedStatement(
            f"schema-qualified COPY is not supported yet: {m.group(1)}")
    table = parts[-1]
    cols = None
    if m.group(2):
        cols = [_unquote_ident(c) for c in _split_quoted(m.group(2), ",")]
    fmt = (m.group(3) or "text").lower()
    if fmt not in ("text", "binary"):
        raise UnsupportedStatement(
            f"COPY FORMAT {fmt.upper()} is not supported yet")
    return table, cols, fmt


_COPY_ESCAPES = {"b": "\b", "f": "\f", "n": "\n", "r": "\r", "t": "\t",
                 "v": "\v", "\\": "\\"}


def _copy_unescape(field: str) -> str:
    out = []
    i = 0
    while i < len(field):
        ch = field[i]
        if ch == "\\" and i + 1 < len(field):
            nxt = field[i + 1]
            out.append(_COPY_ESCAPES.get(nxt, nxt))
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def parse_copy_text(data: bytes, ncols: int) -> list[tuple]:
    """Parse PostgreSQL text-format COPY data into rows of Python values.

    Tab-separated fields, \\N is NULL, backslash escapes are resolved.
    A line containing only \\. ends the data.
    """
    text = data.decode("utf-8", "replace")
    rows: list[tuple] = []
    for line in text.split("\n"):
        line = line.rstrip("\r")
        if not line:
            continue
        if line == "\\.":
            break
        fields = line.split("\t")
        if len(fields) != ncols:
            raise BadCopyFormat(
                f"COPY row has {len(fields)} fields, expected {ncols}")
        rows.append(tuple(
            None if f == "\\N" else _copy_unescape(f) for f in fields))
    return rows


def parse_copy_to_stdout(sql: str) -> tuple[str, str] | None:
    """Parse COPY (query) | table TO STDOUT [(FORMAT text|binary)].

    Returns (select_query, format) or None if the statement is not a
    COPY TO STDOUT we support. The parenthesized query is scanned with
    paren-depth and quote awareness.
    """
    s = _strip_leading_comments(sql).strip().rstrip(";").strip()
    m = re.match(r"(?i)^COPY\s+", s)
    if not m:
        return None
    rest = s[m.end():].lstrip()
    if rest.startswith("("):
        depth = 0
        i = 0
        in_str: str | None = None
        while i < len(rest):
            ch = rest[i]
            if in_str:
                if ch == in_str:
                    in_str = None
            elif ch in "'\"":
                in_str = ch
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    break
            i += 1
        if depth != 0:
            return None
        query = rest[1:i]
        rest = rest[i + 1:].lstrip()
    else:
        m2 = re.match(rf'({_IDENT_RE_SRC}(?:\s*\.\s*{_IDENT_RE_SRC})*)',
                      rest)
        if not m2:
            return None
        query = f"SELECT * FROM {m2.group(1)}"
        rest = rest[m2.end():].lstrip()
    m3 = re.match(r"(?i)^TO\s+STDOUT\b", rest)
    if not m3:
        return None
    rest = rest[m3.end():].strip()
    fmt = "text"
    if rest:
        m4 = re.match(r'(?i)^\(\s*FORMAT\s+"?(\w+)"?\s*\)$', rest)
        if not m4:
            return None
        fmt = m4.group(1).lower()
    if fmt not in ("text", "binary"):
        return None
    return query, fmt


_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def quote_ident(name: str) -> str:
    """Quote an identifier for safe interpolation into SQL."""
    if not _IDENT_RE.match(name):
        raise UnsupportedStatement(f"invalid identifier: {name!r}")
    return f'"{name}"'


def _base_decl_to_typname(decl: str | None) -> str:
    """Map a SQLite declared type to a pg typname (affinity-ish rules)."""
    d = (decl or "").upper()
    for key, name in Backend._DECL_TYPES:
        if key in d:
            return name
    return "bytea" if not d else "numeric"


# Array declared-type suffixes: "[]", "[N]", "ARRAY", "ARRAY[N]" (any
# case, optional whitespace), repeatable for multidimensional arrays.
# SQLite accepts all of these in DDL and PRAGMA table_info preserves
# them verbatim (verified), so no DDL rewrite is needed - only parsing.
_ARRAY_SUFFIX_RE = re.compile(r"\s*(?:ARRAY\s*)?\[\s*\d*\s*\]\s*$", re.I)
_ARRAY_KEYWORD_RE = re.compile(r"\s+ARRAY\s*$", re.I)


def _split_array_decl(decl: str | None) -> tuple[str, int] | None:
    """If decl is an array type, return (base_decl, ndims); else None.

    Must be consulted BEFORE the substring-based _DECL_TYPES matching:
    "int[]" contains "INT" and would otherwise mis-map to scalar int8.
    """
    d = (decl or "").strip()
    ndims = 0
    while d:
        m = _ARRAY_SUFFIX_RE.search(d)
        if m and m.start() > 0:
            d = d[:m.start()]
            ndims += 1
            continue
        m = _ARRAY_KEYWORD_RE.search(d)
        if m and m.start() > 0:
            d = d[:m.start()]
            ndims += 1
            continue
        break
    return (d, ndims) if ndims else None


def _decl_to_typname(decl: str | None) -> str:
    """Map a SQLite declared type to a pg typname (affinity-ish rules).

    Array declarations map to the PG convention array typname
    ("_" + base typname, e.g. "int[]" -> "_int8").
    """
    arr = _split_array_decl(decl)
    if arr is not None:
        base, _ndims = arr
        return "_" + _base_decl_to_typname(base)
    return _base_decl_to_typname(decl)


def _decl_to_oid(decl: str | None) -> int | None:
    """Map a SQLite declared type to a pg type OID, or None when the
    declared type is empty, matches no known mapping, or maps to an OID
    whose wire encoding is not yet well-defined (callers then fall back
    to value inference for that column)."""
    d = (decl or "").upper()
    if not d:
        return None
    arr = _split_array_decl(decl)
    if arr is not None:
        base, _ndims = arr
        oid = Backend._TYPENAME_OID.get("_" + _base_decl_to_typname(base))
        # Same wire-safe gate as scalars: array OIDs enter the set only
        # together with their codecs (serve/arrays.py).
        return oid if oid in _WIRE_SAFE_OIDS else None
    for key, name in Backend._DECL_TYPES:
        if key in d:
            oid = Backend._TYPENAME_OID.get(name)
            # Wire-safe gate: only emit declared OIDs the pgwire frontend
            # can encode correctly (pgwire.py _encode_value +
            # codecs.py / arrays.py). date falls back to value
            # inference until its own codec lands - emitting e.g. OID
            # 1082 for a column whose stored format we do not control
            # would break clients. Keep in sync with the frontend.
            if oid in _WIRE_SAFE_OIDS:
                return oid
            return None
    return None


# OIDs whose wire encoding is well-defined in the pgwire frontend.
# Used by _decl_to_oid to gate declared-type OIDs (see there).
# Array OIDs (serve/arrays.py, text format phase 1): bool[] 1000,
# bytea[] 1001, int2[] 1005, int4[] 1007, text[] 1009, varchar[] 1015,
# int8[] 1016, float4[] 1021, float8[] 1022, uuid[] 2951.
# timestamp 1114 / timestamptz 1184 joined with their codecs
# (serve/codecs.py, int64 µs storage). date 1082 still falls back to
# value inference (no codec yet).
_WIRE_SAFE_OIDS = frozenset({16, 17, 20, 25, 701, 1700, 2950,
                             1000, 1001, 1005, 1007, 1009, 1015, 1016,
                             1021, 1022, 2951, 114, 3802, 1114, 1184})


def _top_level_keyword_pos(sql: str, keyword: str) -> int:
    """Position of KEYWORD at paren depth 0 outside quotes, else -1."""
    depth = 0
    i = 0
    n = len(sql)
    kw = keyword.upper()
    while i < n:
        ch = sql[i]
        if ch == "'":
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    break
                i += 1
        elif ch == '"':
            i += 1
            while i < n and sql[i] != '"':
                i += 1
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(depth - 1, 0)
        elif depth == 0 and (ch.isalpha() or ch == "_"):
            j = i
            while j < n and (sql[j].isalnum() or sql[j] in "_$"):
                j += 1
            if sql[i:j].upper() == kw:
                return i
            i = j
            continue
        i += 1
    return -1


def _split_top_level(s: str) -> list[str]:
    """Split on commas at paren depth 0 outside quotes."""
    parts: list[str] = []
    depth = 0
    buf: list[str] = []
    i = 0
    n = len(s)
    while i < n:
        ch = s[i]
        if ch == "'":
            buf.append(ch)
            i += 1
            while i < n:
                buf.append(s[i])
                if s[i] == "'":
                    if i + 1 < n and s[i + 1] == "'":
                        buf.append(s[i + 1])
                        i += 2
                        continue
                    break
                i += 1
        elif ch == '"':
            buf.append(ch)
            i += 1
            while i < n and s[i] != '"':
                buf.append(s[i])
                i += 1
            if i < n:
                buf.append(s[i])
        elif ch == "(":
            depth += 1
            buf.append(ch)
        elif ch == ")":
            depth = max(depth - 1, 0)
            buf.append(ch)
        elif ch == "," and depth == 0:
            parts.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
        i += 1
    parts.append("".join(buf))
    return parts


_IDENT_RE_SRC = r'(?:"[^"]+"|[A-Za-z_][\w$]*)'
_COLUMN_REF_RE = re.compile(
    rf"^\s*(?:{_IDENT_RE_SRC}\s*\.\s*)?({_IDENT_RE_SRC})"
    rf"(?:\s+(?:AS\s+)?{_IDENT_RE_SRC})?\s*$", re.I)
_TABLE_REF_RE = re.compile(
    rf"^\s*({_IDENT_RE_SRC})(?:\s*\.\s*({_IDENT_RE_SRC}))?", re.I)
_FROM_TAIL_OK_RE = re.compile(
    r"^\s*(?:WHERE\b|GROUP\b|ORDER\b|LIMIT\b|HAVING\b|UNION\b|"
    r"INTERSECT\b|EXCEPT\b|WINDOW\b|;|$)", re.I)


def _unquote_ident(token: str) -> str:
    token = token.strip()
    if token.startswith('"') and token.endswith('"'):
        return token[1:-1].replace('""', '"')
    return token


def _split_quoted(s: str, sep: str) -> list[str]:
    """Split s on sep characters outside double-quoted sections."""
    parts: list[str] = []
    cur: list[str] = []
    in_q = False
    i = 0
    while i < len(s):
        ch = s[i]
        if in_q:
            cur.append(ch)
            if ch == '"':
                if s[i + 1:i + 2] == '"':
                    cur.append('"')
                    i += 2
                    continue
                in_q = False
            i += 1
        elif ch == '"':
            in_q = True
            cur.append(ch)
            i += 1
        elif ch == sep:
            parts.append("".join(cur))
            cur = []
            i += 1
        else:
            cur.append(ch)
            i += 1
    parts.append("".join(cur))
    return parts


def _qualified_parts(name: str) -> list[str]:
    """Split a possibly schema-qualified identifier into unquoted parts.

    Dots inside double quotes do not split; ``""`` inside quotes is an
    escaped quote. Used where a client sends ``"public"."items"`` style
    names (DuckDB's postgres writer does exactly this for COPY).
    """
    return [_unquote_ident(p) for p in _split_quoted(name, ".") if p.strip()]


def _current_setting(name) -> str | None:
    if name is None:
        return None
    return {"timezone": "UTC", "server_version": "16.0",
            "standard_conforming_strings": "on",
            "client_encoding": "UTF8",
            "transaction_isolation": "read committed",
            "search_path": "public"}.get(str(name).lower())


def _to_regclass(conn: sqlite3.Connection, name) -> str | None:
    if not name:
        return None
    parts = _qualified_parts(str(name))
    table = parts[-1] if parts else ""
    row = conn.execute(
        "SELECT name FROM main.sqlite_master WHERE name = ?",
        (table,)).fetchone()
    return row[0] if row else None


def _split_part(s, delim, n) -> str | None:
    """PostgreSQL split_part(string, delimiter, field)."""
    if s is None or delim is None or n is None:
        return None
    if n <= 0:
        return None  # PostgreSQL errors here; we return NULL
    parts = str(s).split(str(delim))
    return parts[n - 1] if n <= len(parts) else ""


# SQLite reserved words that clients may use as column aliases (PostgreSQL
# allows them); unquoted they are syntax errors in SQLite.
_SQLITE_KEYWORDS = frozenset(
    "ABORT ACTION ADD AFTER ALL ALTER ALWAYS ANALYZE AND AS ASC ATTACH "
    "AUTOINCREMENT BEFORE BEGIN BETWEEN BY CASCADE CASE CAST CHECK COLLATE "
    "COLUMN COMMIT CONFLICT CONSTRAINT CREATE CROSS CURRENT CURRENT_DATE "
    "CURRENT_TIME CURRENT_TIMESTAMP DATABASE DEFAULT DEFERRABLE DEFERRED "
    "DELETE DESC DETACH DISTINCT DO DROP EACH ELSE END ESCAPE EXCEPT EXCLUDE "
    "EXCLUSIVE EXISTS EXPLAIN FAIL FILTER FIRST FOLLOWING FOR FOREIGN FROM "
    "FULL GENERATED GLOB GROUP GROUPS HAVING IF IGNORE IMMEDIATE IN INDEX "
    "INDEXED INITIALLY INNER INSERT INSTEAD INTERSECT INTO IS ISNULL JOIN "
    "KEY LAST LEFT LIKE LIMIT MATCH MATERIALIZED NATURAL NO NOT NOTHING "
    "NOTNULL NULL NULLS OF OFFSET ON OR ORDER OTHERS OUTER OVER PARTITION "
    "PLAN PRAGMA PRECEDING PRIMARY QUERY RAISE RANGE RECURSIVE REFERENCES "
    "REGEXP REINDEX RELEASE RENAME REPLACE RESTRICT RETURNING RIGHT "
    "ROLLBACK ROW ROWS SAVEPOINT SELECT SET TABLE TEMP TEMPORARY THEN TIES "
    "TO TRANSACTION TRIGGER UNBOUNDED UNION UNIQUE UPDATE USING VACUUM "
    "VALUES VIEW VIRTUAL WHEN WHERE WINDOW WITH WITHOUT".split())

_ALIAS_RE = re.compile(r"\bAS\s+([A-Za-z_][A-Za-z0-9_]*)\b", re.I)


def rewrite_alias_keywords(sql: str) -> str:
    """Quote column aliases that collide with SQLite reserved words.

    PostgreSQL clients (e.g. DuckDB's postgres extension) emit aliases like
    `AS notnull`, which SQLite rejects as syntax errors. Quoting the alias
    preserves the column name in the result description.
    """
    def repl(m: re.Match) -> str:
        word = m.group(1)
        if word.upper() in _SQLITE_KEYWORDS:
            return f"AS \"{word}\""
        return m.group(0)
    return _ALIAS_RE.sub(repl, sql)


# "public" is the only schema in the emulation; clients qualify table names
# with it ("public"."items"), which SQLite would read as an attached database.
_PUBLIC_QUALIFIER_RE = re.compile(r'"public"\s*\.\s*|\bpublic\s*\.\s*', re.I)

# SQLite only accepts parenthesized expressions as non-constant column
# defaults; PostgreSQL's DEFAULT now() / DEFAULT gen_random_uuid() need
# the parentheses added (the functions themselves are registered on
# every connection in _prepare_conn).
_DEFAULT_FUNC_RE = re.compile(
    r"\bDEFAULT\s+(now|statement_timestamp|transaction_timestamp"
    r"|gen_random_uuid)\s*\(\s*\)", re.I)

# PostgreSQL cast syntax expr::type -> CAST(expr AS type). Handles simple
# identifiers, quoted identifiers and string literals as the operand.
_CAST_RE = re.compile(
    r"((?:[A-Za-z_][A-Za-z0-9_]*\.)?[A-Za-z_][A-Za-z0-9_]*"
    r"|\"[^\"]*\"|'[^']*')::([A-Za-z_][A-Za-z0-9_]*)")

# ILIKE operand: parameter, string/quoted literal, (dotted) identifier or
# a simple parenthesized expression. Complex operands are not rewritten
# (they fail loudly in SQLite rather than producing wrong results).
_ILIKE_OPERAND = (r"(?:\?\d*|'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\""
                  r"|[A-Za-z_][\w$]*(?:\.[A-Za-z_][\w$]*)*|\([^()]*\))")
_ILIKE_RE = re.compile(
    r"(" + _ILIKE_OPERAND + r")\s+ILIKE\s+(" + _ILIKE_OPERAND + r")", re.I)


def _ilike_repl(m: re.Match) -> str:
    """a ILIKE b -> lower(a) LIKE lower(b) (PostgreSQL ILIKE semantics
    for the common single-byte-alphabet case)."""
    return f"lower({m.group(1)}) LIKE lower({m.group(2)})"

# SELECT ... FOR UPDATE/SHARE locking clauses. SQLite has no row locks;
# in Phase-1 lease mode the store-side write lease already serializes
# writers, so the clause is stripped (documented in
# docs/unity-catalog-pgwire.md). Stripped to end of statement.
_FOR_LOCK_RE = re.compile(
    r"\s+FOR\s+(?:NO\s+KEY\s+UPDATE|KEY\s+SHARE|UPDATE|SHARE)\b[^;]*$",
    re.I | re.S)

# PostgreSQL OFFSET/FETCH pagination (Hibernate 6's PostgreSQL dialect
# emits "offset ? rows fetch first ? rows only"); SQLite wants
# LIMIT/OFFSET. An OFFSET without FETCH becomes LIMIT -1 OFFSET n
# (SQLite requires LIMIT before OFFSET). FETCH ... WITH TIES is not
# rewritten and fails loudly in SQLite.
_OFFSET_FETCH_RE = re.compile(
    r"\s+offset\s+(\?\d*|\d+)\s+rows?\s+"
    r"fetch\s+(?:first|next)\s+(\?\d*|\d+)\s+rows?\s+only\b", re.I)
_FETCH_ONLY_RE = re.compile(
    r"\s+fetch\s+(?:first|next)\s+(\?\d*|\d+)\s+rows?\s+only\b", re.I)
_OFFSET_ONLY_RE = re.compile(
    r"\s+offset\s+(\?\d*|\d+)\s+rows?\b(?!\s+fetch\b)", re.I)

# ALTER TABLE ... ALTER [COLUMN] ... (SET DATA) TYPE ..., ADD CONSTRAINT
# and DROP CONSTRAINT: SQLite cannot run these natively, so _run_one
# hands them to serve/altersql.py, which rebuilds the table with the
# rewritten CREATE TABLE statement (see docs/unity-catalog-pgwire.md).


def rewrite_sql(sql: str) -> str:
    """Translate PostgreSQL-isms in client SQL to SQLite-executable SQL.

    Strips the "public" schema qualifier, parenthesizes DEFAULT now()-
    style function defaults (SQLite requirement), rewrites :: casts,
    quotes aliases that collide with SQLite reserved words, rewrites
    ILIKE to lower() LIKE lower(), strips FOR UPDATE/SHARE locking
    clauses, and translates OFFSET/FETCH pagination to LIMIT/OFFSET.
    Applied to every statement before execution; known limitations:
    rewrites inside string literals are not excluded. The array SQL
    surface (subscripts, ANY/ALL, unnest, ARRAY[] literals, @>/<@/&&)
    is a separate quote-aware pass appended here (serve/arraysql.py;
    DDL excluded there).
    """
    sql = _PUBLIC_QUALIFIER_RE.sub("", sql)
    sql = _DEFAULT_FUNC_RE.sub(r"DEFAULT (\1())", sql)
    sql = _CAST_RE.sub(r"CAST(\1 AS \2)", sql)
    sql = rewrite_alias_keywords(sql)
    sql = _ILIKE_RE.sub(_ilike_repl, sql)
    sql = _FOR_LOCK_RE.sub("", sql)
    sql = _OFFSET_FETCH_RE.sub(r" LIMIT \2 OFFSET \1", sql)
    sql = _FETCH_ONLY_RE.sub(r" LIMIT \1", sql)
    sql = _OFFSET_ONLY_RE.sub(r" LIMIT -1 OFFSET \1", sql)
    # Lazy import: arraysql imports this module (error classes,
    # first_keyword), so the import cannot live at module top.
    from .arraysql import rewrite_array_sql
    return rewrite_array_sql(sql)


@dataclass
class ResolvedDatabase:
    """A client-visible database name resolved to a blobsql database.

    container: the blobsql container (an instance in instance mode).
    db_name: the blobsql database name inside the container.
    wire_name: the client-visible name (startup packet ``database``).
    scope: stable per-instance key; the Backend uses it for per-instance
    snapshot subdirectories (empty in single-container mode).
    """

    container: Container
    db_name: str
    wire_name: str
    scope: str


_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")


class InstanceRouter:
    """Maps a client-visible database name to a blobsql (container, database).

    See the module docstring for the two topologies. Routers refresh the
    container manifest on resolve, so databases created after the server
    started (e.g. new branches) are connectable immediately.
    """

    def resolve(self, wire_name: str) -> ResolvedDatabase:
        raise NotImplementedError

    def wire_names(self, container: Container) -> list[str]:
        """All client-visible names of the databases in ``container``."""
        raise NotImplementedError

    def list_visible(self) -> list[str]:
        """Names for the startup banner."""
        raise NotImplementedError

    def containers(self) -> list[Container]:
        """All containers this router can route to (for background jobs
        such as the WAL applier)."""
        raise NotImplementedError


class SingleContainerRouter(InstanceRouter):
    """Legacy mode: one container; the PG database name is the blobsql
    database name inside it."""

    def __init__(self, container: Container):
        if container.cache is None:
            raise ValueError(
                "serve Backend requires a Container with a block cache")
        self.container = container

    def resolve(self, wire_name: str) -> ResolvedDatabase:
        self.container.refresh_if_changed()
        if wire_name not in self.container.list_databases():
            raise UnknownDatabase(f'database "{wire_name}" does not exist')
        return ResolvedDatabase(self.container, wire_name, wire_name, "")

    def wire_names(self, container: Container) -> list[str]:
        self.container.refresh_if_changed()
        return self.container.list_databases()

    def list_visible(self) -> list[str]:
        return self.container.list_databases()

    def containers(self) -> list[Container]:
        return [self.container]


class InstanceMapRouter(InstanceRouter):
    """Instance mode with an explicit map of instance name -> Container.

    ``instance`` routes to the container's ``default_db`` database and
    ``instance/branch`` to the ``branch`` database (branches are databases
    within the instance container, forked with copy_database).
    """

    def __init__(self, instances: dict[str, Container],
                 default_db: str = "main"):
        if not instances:
            raise ValueError("instance mode requires at least one instance")
        for name, container in instances.items():
            if not _NAME_RE.match(name):
                raise ValueError(f"invalid instance name: {name!r}")
            if container.cache is None:
                raise ValueError(f"instance {name!r} requires a Container "
                                 "with a block cache")
        self.instances = dict(instances)
        self.default_db = default_db
        self._names = {id(c): n for n, c in self.instances.items()}

    def _split(self, wire_name: str) -> tuple[str, str]:
        instance, _, branch = wire_name.partition("/")
        if (not _NAME_RE.match(instance)
                or (branch and not _NAME_RE.match(branch))):
            raise UnknownDatabase(f'database "{wire_name}" does not exist')
        return instance, branch or self.default_db

    def resolve(self, wire_name: str) -> ResolvedDatabase:
        instance, db_name = self._split(wire_name)
        container = self.instances.get(instance)
        if container is None:
            raise UnknownDatabase(f'database "{wire_name}" does not exist')
        container.refresh_if_changed()
        if db_name not in container.list_databases():
            raise UnknownDatabase(f'database "{wire_name}" does not exist')
        return ResolvedDatabase(container, db_name, wire_name, instance)

    def wire_names(self, container: Container) -> list[str]:
        instance = self._names.get(id(container))
        container.refresh_if_changed()
        if instance is None:
            return sorted(container.list_databases())
        return sorted(
            instance if db == self.default_db else f"{instance}/{db}"
            for db in container.list_databases())

    def list_visible(self) -> list[str]:
        return sorted(self.instances)

    def containers(self) -> list[Container]:
        return list(self.instances.values())


class RootPrefixRouter(InstanceMapRouter):
    """Instance mode with a store root URI: instance containers are opened
    lazily at ``<root>/<instance>``. Currently fs:// roots only (one
    directory per instance); other backends use the explicit instances map.
    """

    def __init__(self, root_uri: str, cache_root: str,
                 default_db: str = "main"):
        if not root_uri.startswith("fs://"):
            raise ValueError(
                "store-root currently supports fs:// roots only; use the "
                "instances map for other backends")
        if not cache_root:
            raise ValueError("instance mode requires a cache root directory")
        self.root_uri = root_uri.rstrip("/")
        self.cache_root = cache_root
        self.default_db = default_db
        self.instances: dict[str, Container] = {}
        self._names: dict[int, str] = {}
        self._lock = threading.Lock()

    def _container_for(self, instance: str) -> Container | None:
        with self._lock:
            container = self.instances.get(instance)
            if container is None:
                try:
                    store = store_from_uri(f"{self.root_uri}/{instance}")
                    container = open_container(
                        store,
                        cache_dir=os.path.join(self.cache_root, instance),
                        name=instance)
                    container.refresh_if_changed()  # ManifestError if absent
                except (StorageError, ManifestError):
                    return None
                self.instances[instance] = container
                self._names[id(container)] = instance
            return container

    def resolve(self, wire_name: str) -> ResolvedDatabase:
        instance, db_name = self._split(wire_name)
        container = self._container_for(instance)
        if container is None:
            raise UnknownDatabase(f'database "{wire_name}" does not exist')
        container.refresh_if_changed()
        if db_name not in container.list_databases():
            raise UnknownDatabase(f'database "{wire_name}" does not exist')
        return ResolvedDatabase(container, db_name, wire_name, instance)

    def list_visible(self) -> list[str]:
        return [f"{self.root_uri}/*"]

    def containers(self) -> list[Container]:
        with self._lock:
            return list(self.instances.values())


@dataclass
class UserEntry:
    """One entry of the ephemeral, startup-injected user configuration.

    password: plaintext password (SCRAM verifiers are computed from it on
    the fly; cleartext/MD5 modes compare it directly).
    verifier: precomputed PostgreSQL-format SCRAM verifier (alternative to
    ``password`` for scram auth).
    databases: None = CONNECT grant on every database (the default);
    otherwise the list of client-visible database names the user may
    connect to.
    """

    password: str | None = None
    verifier: str | None = None
    databases: list[str] | None = None


def _user_entry(value) -> UserEntry:
    if isinstance(value, UserEntry):
        return value
    if isinstance(value, str):
        return UserEntry(password=value)
    if isinstance(value, dict):
        return UserEntry(password=value.get("password"),
                         verifier=value.get("verifier"),
                         databases=value.get("databases"))
    raise ValueError(f"invalid user entry: {value!r}")


class ConnectionState:
    """Per-connection state shared by the simple and extended protocol paths.

    Holds the resolved database (container + blobsql database name) and the
    explicit transaction (if any): one WriteSession whose lease is held for
    the whole BEGIN..COMMIT span, plus its working-copy connection.
    Dropping the connection rolls the transaction back.
    """

    def __init__(self, backend: "Backend", resolved: ResolvedDatabase,
                 user: str):
        self.backend = backend
        self.resolved = resolved
        self.container = resolved.container
        self.db_name = resolved.db_name      # blobsql name (reader/writer)
        self.wire_name = resolved.wire_name  # client-visible name (catalog)
        self.user = user
        self.tx: WriteSession | None = None
        self.tx_conn: sqlite3.Connection | None = None
        # Logical transaction flag. BEGIN sets it without acquiring the
        # write lease; the WriteSession (lease + working-copy snapshot)
        # is deferred to the first write statement, as PostgreSQL's
        # BEGIN takes no locks. Reads before the first write run on
        # fresh reader snapshots (read committed).
        self.tx_open = False
        self.tx_failed = False
        # Statements executed on the transaction's working copy, in order
        # (writes and savepoint control only). Used to replay the
        # transaction on a fresh snapshot when its COMMIT loses a
        # concurrent-update race; None marks the transaction
        # non-replayable (e.g. it contains a COPY, whose data is not in
        # the log).
        self.tx_log: list[tuple[str, list | None]] | None = None
        self.tx_replaying = False
        # synchronous_commit GUC: session default (derived from the
        # backend's wal_sync flag) plus a SET LOCAL override for the
        # current transaction. Read at COMMIT time, as in PostgreSQL.
        self.synchronous_commit = ("remote_apply" if backend.wal_sync
                                   else "on")
        self.tx_synchronous_commit: str | None = None
        # lock_timeout GUC: session value plus a SET LOCAL override for
        # the current transaction, in seconds (None = use the backend's
        # lease_wait default; 0 = disabled, also the default). Maps to
        # the write-lease wait, which fails with 55P03 on expiry - the
        # same SQLSTATE PostgreSQL raises for lock_timeout.
        self.lock_timeout: float | None = None
        self.tx_lock_timeout: float | None = None

    @property
    def in_tx(self) -> bool:
        """Logical transaction state (BEGIN..COMMIT/ROLLBACK span)."""
        return self.tx_open

    def status(self) -> bytes:
        """ReadyForQuery status byte: I idle, T in transaction, E failed."""
        if self.tx_failed:
            return b"E"
        return b"T" if self.in_tx else b"I"

    def close(self) -> None:
        """Roll back any open transaction (connection drop = rollback);
        release this session's advisory locks, as PostgreSQL does at
        session end."""
        from . import jdbcmeta
        jdbcmeta.release_xact_locks(self)
        jdbcmeta.release_session_locks(self)
        if self.in_tx:
            self.backend.abort_tx(self)


class Backend:
    """Dialect-agnostic execution backend shared by all wire frontends.

    Routing: either a single ``container`` (legacy mode: the client-visible
    database name is the blobsql database name inside it) or a ``router``
    (instance mode: each instance is its own container,
    ``instance`` -> its ``main`` database, ``instance/branch`` -> the
    ``branch`` database). ``snapshot_dir`` is the root for materialized
    read snapshots; instance mode adds a per-instance subdirectory
    (snapshot files are named by database name and version, so instances
    must not share one directory).
    auth: "trust" (no password), "password" (cleartext), "md5" or "scram"
    (SCRAM-SHA-256). users: mapping of user name -> password string,
    UserEntry, or dict (password / verifier / databases). The user
    configuration is ephemeral startup config injected by the operator
    (the control plane); the server holds no authoritative state.
    default_password: password accepted for any user not in ``users``
    (used when the operator configures one shared password).
    wal: Phase 2 WAL write mode. Write sessions append WAL entries (no
    lease, no manifest CAS) instead of committing the manifest directly;
    a serverless applier (:class:`WalApplier`, another process, or the
    ``blobsql apply`` CLI) folds pending entries into the manifest.
    Readers fold the pending WAL tail, so a committed write is visible to
    the next read immediately. Autocommit writes retry internally on
    snapshot staleness; an explicit transaction whose COMMIT races a
    concurrent writer fails with SQLSTATE 40001 (serialization failure)
    and the client retries the whole transaction, as in PostgreSQL.
    Do not run Phase 1 and WAL writers against the same database
    concurrently: WAL sessions take no lease, so the Phase 1 lease does
    not serialize them.
    wal_self_apply: opportunistic self-apply threshold passed to write
    sessions (0 = never).
    wal_sync: full-sync mode - WAL writes return success only after their
    entry is folded into the manifest (applied ring), closing the
    append-to-fold silent-loss window; costs one fold pass of latency
    per commit. Requires wal=True. Do not mix sync and async WAL writers
    on the same database.
    wal_sync_timeout: seconds a full-sync commit waits for its fold
    before failing.
    wal_max_retries: bounded internal retries of an autocommit WAL write
    that keeps losing the snapshot race (then the client gets 40001).
    lease_wait / tx_lease_ttl: Phase 1 lease tuning - wait up to
    lease_wait seconds for a contested lease (autocommit writes and
    commit critical sections), and size the lease TTL with tx_lease_ttl.
    Explicit transactions do NOT hold the lease for their lifetime: they
    snapshot at their first write and take the lease only inside COMMIT,
    replaying their recorded statements on a fresh snapshot when the tip
    moved (up to tx_replay_max times, then 40001) - holding it for the
    whole transaction self-deadlocks clients that write on a second
    connection mid-transaction. Unused in WAL mode (WAL
    sessions take no lease).
    """

    def __init__(self, container: Container | None = None,
                 snapshot_dir: str = "", auth: str = "trust",
                 users: dict | None = None,
                 default_password: str | None = None,
                 router: InstanceRouter | None = None,
                 wal: bool = False, wal_self_apply: int = 0,
                 wal_max_retries: int = 10, lease_wait: float = 60.0,
                 tx_lease_ttl: float = TX_LEASE_TTL,
                 wal_sync: bool = False, wal_sync_timeout: float = 30.0,
                 tx_replay_max: int = 3):
        if router is None:
            if container is None:
                raise ValueError(
                    "serve Backend requires a container or a router")
            router = SingleContainerRouter(container)
        if auth not in ("trust", "password", "md5", "scram"):
            raise ValueError(f"unknown auth mode: {auth!r}")
        if wal_sync and not wal:
            raise ValueError("wal_sync requires wal=True")
        self.router = router
        self.snapshot_dir = snapshot_dir
        self.auth = auth
        self.users = {name: _user_entry(u)
                      for name, u in (users or {}).items()}
        self.default_password = default_password
        self.wal = wal
        self.wal_self_apply = wal_self_apply
        self.wal_max_retries = max(1, wal_max_retries)
        self.wal_sync = wal_sync
        self.wal_sync_timeout = wal_sync_timeout
        self.lease_wait = lease_wait
        self.tx_lease_ttl = tx_lease_ttl
        self.tx_replay_max = max(0, tx_replay_max)

    def _guc_value(self, state: "ConnectionState") -> str:
        """Effective synchronous_commit value: the SET LOCAL override when
        inside a transaction, else the session value."""
        if state.in_tx and state.tx_synchronous_commit is not None:
            return state.tx_synchronous_commit
        return state.synchronous_commit

    def _lease_wait_for(self, state: "ConnectionState") -> float:
        """Write-lease wait for this connection: the lock_timeout GUC
        when set (SET LOCAL override inside a transaction, else the
        session value), else the backend default. 0 (PostgreSQL's
        "disabled") falls back to the backend default - blobsql always
        bounds the wait rather than waiting forever."""
        value = state.lock_timeout
        if state.in_tx and state.tx_lock_timeout is not None:
            value = state.tx_lock_timeout
        if not value:
            return self.lease_wait
        return value

    def _consistency_for(self, state: "ConnectionState") -> str:
        """WriteSession consistency for this connection's current GUC
        value, mapped through the active write mode (WAL vs Phase 1)."""
        return _guc_to_consistency(self._guc_value(state), self.wal)

    def _handle_guc(self, state: "ConnectionState", sql: str,
                    keyword: str) -> Result:
        """SET / SHOW / RESET for GUCs.

        synchronous_commit follows PostgreSQL semantics: bare SET inside
        a transaction behaves like SET LOCAL (transaction-scoped); SET
        SESSION is session-wide; SET LOCAL outside a transaction is a
        no-op (PG emits a warning). The value is read at COMMIT time, so
        SET LOCAL inside a transaction controls that transaction's commit
        consistency. Other GUCs are answered from a fixed table (SHOW) or
        accepted as documented no-ops (SET/RESET of benign session GUCs);
        unknown names are refused like PostgreSQL.
        """
        if keyword == "SHOW":
            m = _SHOW_GUC_RE.match(sql)
            name = _guc_name(m.group(1)) if m else ""
            if name == "synchronous_commit":
                return Result(columns=["synchronous_commit"],
                              rows=[(self._guc_value(state),)],
                              tag="SHOW", keyword=keyword)
            if name == "lock_timeout":
                # The effective wait a lock (write-lease) acquisition
                # can take on this connection.
                return Result(columns=["lock_timeout"],
                              rows=[(_format_lock_timeout(
                                  self._lease_wait_for(state)),)],
                              tag="SHOW", keyword=keyword)
            if name in _SHOW_FIXED_GUCS:
                return Result(columns=[name.replace(" ", "_")],
                              rows=[(_SHOW_FIXED_GUCS[name],)],
                              tag="SHOW", keyword=keyword)
            raise InvalidParameterValue(
                f"unrecognized configuration parameter \"{name}\"")
        if keyword == "RESET":
            m = _RESET_GUC_RE.match(sql)
            name = _guc_name(m.group(1)) if m else ""
            if name in ("role", "session_authorization"):
                # RESET ROLE / RESET SESSION AUTHORIZATION: trust auth
                # has no roles; no-op like SET ROLE.
                return Result(tag="RESET", keyword=keyword)
            if name == "synchronous_commit":
                default = "remote_apply" if self.wal_sync else "on"
                if state.in_tx:
                    state.tx_synchronous_commit = None
                state.synchronous_commit = default
                return Result(tag="RESET", keyword=keyword)
            if name == "lock_timeout":
                state.tx_lock_timeout = None
                state.lock_timeout = None
                return Result(tag="RESET", keyword=keyword)
            if name in _SET_IGNORED_GUCS:
                return Result(tag="RESET", keyword=keyword)
            raise InvalidParameterValue(
                f"unrecognized configuration parameter \"{name}\"")
        if _SET_TX_CHAR_RE.match(sql):
            # SET [SESSION] CHARACTERISTICS AS TRANSACTION ...: blobsql
            # is always read committed; accepted as a no-op.
            return Result(tag="SET", keyword=keyword)
        if _SET_ROLE_RE.match(sql):
            # SET ROLE 'name' / SET SESSION AUTHORIZATION: Flyway's
            # user-probe dance. blobsql is trust auth with no roles;
            # accepted as a no-op.
            return Result(tag="SET", keyword=keyword)
        m = _SET_GUC_RE.match(sql)
        if not m:
            raise InvalidStatementSyntax(
                "syntax error at or near \"SET\"")
        scope, raw_name, raw_value = m.groups()
        name = _guc_name(raw_name)
        if name in _SET_IGNORED_GUCS:
            return Result(tag="SET", keyword=keyword)
        if name == "lock_timeout":
            # Enforced as the write-lease wait (55P03 on expiry), the
            # blobsql equivalent of PostgreSQL's lock wait.
            seconds = _parse_lock_timeout(raw_value)
            scope = (scope or "").upper()
            if scope == "LOCAL":
                if state.in_tx:
                    state.tx_lock_timeout = seconds
                # outside a transaction: no-op (PG emits a warning)
            elif scope == "SESSION":
                state.lock_timeout = seconds
            elif state.in_tx:
                state.tx_lock_timeout = seconds  # bare SET in tx = LOCAL
            else:
                state.lock_timeout = seconds
            return Result(tag="SET", keyword=keyword)
        if name != "synchronous_commit":
            raise InvalidParameterValue(
                f"unrecognized configuration parameter \"{name}\"")
        value = raw_value.strip().strip("'").strip('"').lower()
        if value not in _SYNCHRONOUS_COMMIT_VALUES:
            raise InvalidParameterValue(
                f"invalid value for parameter \"synchronous_commit\": "
                f"\"{raw_value.strip()}\"")
        scope = (scope or "").upper()
        if scope == "LOCAL":
            if state.in_tx:
                state.tx_synchronous_commit = value
            # outside a transaction: no-op (PG emits a warning)
        elif scope == "SESSION":
            state.synchronous_commit = value
        elif state.in_tx:
            state.tx_synchronous_commit = value  # bare SET in tx = LOCAL
        else:
            state.synchronous_commit = value
        return Result(tag="SET", keyword=keyword)

    # -- identity / catalog / auth ------------------------------------------

    def resolve(self, wire_name: str) -> ResolvedDatabase:
        return self.router.resolve(wire_name)

    def list_databases(self) -> list[str]:
        """Client-visible names for the startup banner (database names in
        single-container mode, instance names in instance mode)."""
        return self.router.list_visible()

    def password_for(self, user: str) -> str | None:
        """Stored password for a user (None if unknown and no default)."""
        entry = self.users.get(user)
        if entry is not None and entry.password is not None:
            return entry.password
        return self.default_password

    def check_password(self, user: str, password: str) -> bool:
        if self.auth == "trust":
            return True
        expected = self.password_for(user)
        if expected is None:
            return False
        return hmac.compare_digest(expected, password)

    def scram_verifier(self, user: str) -> ScramVerifier | None:
        """Verifier for a SCRAM exchange. None means an unknown user: the
        handler runs a mock exchange that fails at the proof check."""
        entry = self.users.get(user)
        if entry is not None and entry.verifier:
            return parse_verifier(entry.verifier)
        password = self.password_for(user)
        if password is None:
            return None
        return verifier_from_password(password)

    def authorize(self, user: str, database: str) -> None:
        """CONNECT grant check: default allow; a user entry with a
        ``databases`` list is restricted to those client-visible names."""
        entry = self.users.get(user)
        if (entry is not None and entry.databases is not None
                and database not in entry.databases):
            raise InsufficientPrivilege(
                f'permission denied for database "{database}"')

    def _snapdir(self, state: "ConnectionState") -> str:
        scope = state.resolved.scope
        return (os.path.join(self.snapshot_dir, scope)
                if scope else self.snapshot_dir)

    # -- transactions ------------------------------------------------------------

    def begin_tx(self, state: ConnectionState) -> None:
        """Open a logical transaction without acquiring the write lease.

        The WriteSession (lease + working-copy snapshot) is created by
        _ensure_tx_session at the first write statement, so overlapping
        transactions on different connections can coexist as in
        PostgreSQL; concurrent writers serialize at their first write
        (the loser waits up to lease_wait, then proceeds on a fresh
        snapshot) instead of failing at BEGIN.
        """
        if state.tx_open:
            raise DuplicateTransaction(
                "there is already a transaction in progress")
        state.tx_open = True
        state.tx_failed = False
        state.tx_log = []
        state.tx_replaying = False

    def _ensure_tx_session(self, state: ConnectionState) -> None:
        """Create the transaction's WriteSession on first use.

        The session defers the write lease to COMMIT (defer_lease, Phase 1
        only), so the transaction holds no lease between statements and
        overlapping transactions on different connections can coexist; a
        COMMIT that loses a concurrent-update race replays the
        transaction's recorded statements on a fresh snapshot (commit_tx).
        WAL mode sessions never take a lease and keep their documented
        40001-on-conflict contract (no replay).
        """
        if state.tx is not None:
            return
        session = WriteSession(state.container, state.db_name,
                               owner=state.user or None,
                               consistency=self._consistency_for(state),
                               lease_ttl=self.tx_lease_ttl,
                               lease_wait=self._lease_wait_for(state),
                               wal=self.wal, delta=self.wal,
                               wal_self_apply_threshold=self.wal_self_apply,
                               wal_fold_timeout=self.wal_sync_timeout,
                               defer_lease=not self.wal)
        session.__enter__()
        state.tx = session
        state.tx_conn = session.connect()
        self._prepare_conn(state.tx_conn, state.wire_name)

    def commit_tx(self, state: ConnectionState) -> str:
        """Commit the explicit transaction; returns the command tag.

        COMMIT outside a transaction is a no-op (PostgreSQL warns; we stay
        silent). COMMIT inside a failed transaction rolls back and reports
        "ROLLBACK", as PostgreSQL does.

        The transaction's Phase 1 session defers the write lease to this
        commit, so another connection may have committed since the
        transaction snapshotted the tip. When that happens the commit
        raises WriteConflict and the transaction is REPLAYED: its
        recorded statements re-execute on a fresh snapshot and the commit
        is retried (up to tx_replay_max times). Replay never duplicates
        writes (the transaction never committed) and never clobbers the
        concurrent commit; what it cannot preserve is serializability
        with reads the client already saw - the same anomaly
        read-committed isolation allows. A transaction that cannot be
        replayed (COPY content, exhausted retries, a replayed statement
        that now fails) rolls back with SQLSTATE 40001. WAL explicit
        transactions keep their 40001-on-conflict contract (no replay).
        """
        if not state.in_tx:
            return "COMMIT"
        failed = state.tx_failed
        # read the GUC while in_tx still holds, so a SET LOCAL override
        # applies to this COMMIT (PostgreSQL reads the value at COMMIT time)
        consistency = self._consistency_for(state)
        if failed:
            self._drop_tx_session(state)
            self._clear_tx(state)
            return "ROLLBACK"
        attempts = 0
        while True:
            session, conn = state.tx, state.tx_conn
            if session is None:
                # no write ever happened: nothing to commit
                self._clear_tx(state)
                return "COMMIT"
            try:
                conn.commit()
                conn.close()
                session.consistency = consistency
                session.commit()
                session.__exit__(None, None, None)
                self._clear_tx(state)
                return "COMMIT"
            except (WriteConflict, WalSnapshotStale):
                try:
                    conn.close()
                except Exception:
                    pass
                session.abort()
                state.tx = None
                state.tx_conn = None
                # Replay is a Phase 1 (non-WAL) mechanism: WAL explicit
                # transactions keep their documented 40001 contract (the
                # client retries the whole transaction).
                if (not session.defer_lease or state.tx_log is None
                        or attempts >= self.tx_replay_max):
                    self._clear_tx(state)
                    raise
                attempts += 1
                try:
                    state.tx_replaying = True
                    self._ensure_tx_session(state)
                    for sql, params in state.tx_log:
                        self._run_one(state.tx_conn, sql,
                                      first_keyword(sql), params,
                                      state=state)
                except Exception as replay_err:
                    self._drop_tx_session(state)
                    self._clear_tx(state)
                    raise TransactionRollback(
                        "transaction replay failed after a concurrent "
                        f"update: {replay_err}") from replay_err
                finally:
                    state.tx_replaying = False
            except Exception:
                try:
                    conn.close()
                except Exception:
                    pass
                session.abort()
                self._clear_tx(state)
                raise

    def _drop_tx_session(self, state: ConnectionState) -> None:
        """Abort and detach the transaction's write session, if any."""
        session, conn = state.tx, state.tx_conn
        state.tx = None
        state.tx_conn = None
        if session is None:
            return
        try:
            conn.close()
        except Exception:
            pass
        session.abort()

    def _clear_tx(self, state: ConnectionState) -> None:
        """Reset all per-transaction state (transaction is over)."""
        state.tx = None
        state.tx_conn = None
        state.tx_open = False
        state.tx_failed = False
        state.tx_synchronous_commit = None
        state.tx_lock_timeout = None
        state.tx_log = None
        state.tx_replaying = False

    def abort_tx(self, state: ConnectionState) -> str:
        """Roll back the explicit transaction; returns the command tag."""
        if not state.in_tx:
            return "ROLLBACK"
        self._drop_tx_session(state)
        self._clear_tx(state)
        return "ROLLBACK"

    # -- execution -------------------------------------------------------------

    def _wal_write(self, state: ConnectionState, run) -> None:
        """Run ``run(conn)`` inside one WAL-mode write session and append
        one WAL entry for the whole unit of work (same atomicity as the
        Phase 1 single manifest commit).

        Bounded internal retry: a concurrent writer may append entries our
        snapshot did not see (WalSnapshotStale - our entry is deleted
        before the raise, so retrying is safe), or our snapshot may include
        a concurrent pending row that its writer later retracts
        (IntegrityError). Nothing has been returned to the client yet, so
        re-executing the whole unit of work on a fresh snapshot is safe.
        Explicit transactions do NOT use this helper: their client has
        already seen intermediate results, so a staleness conflict
        surfaces as SQLSTATE 40001 and the client retries the transaction.
        """
        for attempt in range(self.wal_max_retries):
            try:
                with WriteSession(state.container, state.db_name,
                                  owner=state.user or None,
                                  consistency=self._consistency_for(state),
                                  wal=True, delta=True,
                                  wal_self_apply_threshold=self.wal_self_apply,
                                  wal_fold_timeout=self.wal_sync_timeout
                                  ) as session:
                    conn = session.connect()
                    self._prepare_conn(conn, state.wire_name)
                    try:
                        result = run(conn)
                        conn.commit()
                    finally:
                        conn.close()
                    session.commit()
                    return result
            except WalSnapshotStale:
                continue
            except sqlite3.IntegrityError:
                if attempt + 1 >= self.wal_max_retries:
                    raise
                continue
        raise WriteConflict(
            f"WAL write to {state.db_name!r} kept losing the snapshot "
            f"race after {self.wal_max_retries} retries")

    def execute_batch(self, state: ConnectionState, sql: str) -> list[Result]:
        """Execute a simple-protocol query string (possibly multi-statement).

        Without transaction-control keywords the whole batch keeps the
        phase-1 semantics: all-read batches run on the read path, anything
        containing a write runs as ONE implicit transaction (a single
        serverless write session, one atomic manifest commit). With
        transaction-control keywords (or inside an explicit transaction)
        statements are dispatched one by one.
        """
        self._check_database(state)
        statements = split_statements(sql)
        if not statements:
            return []
        keywords = [first_keyword(s) for s in statements]
        words = [lead_words(s, 2) for s in statements]
        if any(kw in DISPATCH_KEYWORDS for kw in keywords):
            return [self._dispatch(state, s, kw, w, None)
                    for s, kw, w in zip(statements, keywords, words)]
        if state.tx_failed:
            raise TransactionAborted(
                "current transaction is aborted, commands ignored until "
                "end of transaction block")
        if state.tx is not None:
            return [self._run_one(state.tx_conn, s, kw, state=state)
                    for s, kw in zip(statements, keywords)]
        if state.in_tx:
            # Lazy transaction without a write session yet: all-read
            # batches run on a fresh reader snapshot; any write opens
            # the session first (lease + snapshot), then the whole
            # batch runs on the working copy.
            if all(kw in READ_KEYWORDS for kw in keywords):
                return self._execute_read(state, statements, keywords,
                                          [None] * len(statements))
            self._ensure_tx_session(state)
            return [self._run_one(state.tx_conn, s, kw, state=state)
                    for s, kw in zip(statements, keywords)]
        if all(kw in READ_KEYWORDS for kw in keywords):
            return self._execute_read(state, statements, keywords,
                                      [None] * len(statements))
        return self._execute_write(state, statements, keywords,
                                   [None] * len(statements))

    def execute_one(self, state: ConnectionState, sql: str,
                    params: list | None = None) -> list[Result]:
        """Execute a single statement (extended-protocol Execute).

        sql is the translated statement (? placeholders); params are aligned
        with the placeholders. Autocommit unless an explicit transaction is
        open on the connection.
        """
        self._check_database(state)
        keyword = first_keyword(sql)
        words = lead_words(sql, 2)
        return [self._dispatch(state, sql, keyword, words, params)]

    def describe(self, state: ConnectionState, sql: str,
                 params: list | None = None
                 ) -> tuple[list[str], list[tuple], list[int | None]] | None:
        """Learn a read statement's result columns by executing it.

        Returns (column names, sample rows for type inference,
        declared-type OIDs), or None for write-classified statements (the
        frontend answers NoData). Runs on the transaction's working copy
        when the transaction has opened its write session (uncommitted
        writes are visible); a lazy transaction without writes yet is
        described on a fresh reader snapshot.
        SHOW is described through the GUC handler (JDBC clients rely on
        the RowDescription; its column is text).
        """
        keyword = first_keyword(sql)
        if keyword == "SHOW":
            res = self._handle_guc(state, sql, "SHOW")
            return (res.columns, res.rows,
                    [25] * len(res.columns))  # 25 = text
        # Intercepted metadata shapes need a RowDescription too (same
        # lesson as SHOW): answer them here exactly as _run_one would.
        from . import jdbcmeta
        kind = jdbcmeta.match(sql)
        if kind is not None:
            if state.tx is not None:
                return jdbcmeta.answer(kind, state.tx_conn, sql,
                                       params or [], state.wire_name, state)
            reader = Reader(state.container, state.db_name,
                            self._snapdir(state))
            conn = reader.connect()
            self._prepare_conn(conn, state.wire_name)
            try:
                return jdbcmeta.answer(kind, conn, sql, params or [],
                                       state.wire_name, state)
            finally:
                conn.close()
        if keyword not in READ_KEYWORDS:
            return None
        if state.tx is not None:
            self._prepare_catalog(state.tx_conn, sql, state)
            rewritten = rewrite_sql(sql)
            cur = state.tx_conn.execute(rewritten, params or ())
            rows = cur.fetchmany(8)
            cols = [d[0] for d in cur.description] if cur.description else []
            oids = (self._declared_col_oids(state.tx_conn, rewritten, cols)
                    if cols else [])
            return cols, rows, oids
        reader = Reader(state.container, state.db_name, self._snapdir(state))
        conn = reader.connect()
        self._prepare_conn(conn, state.wire_name)
        try:
            self._prepare_catalog(conn, sql, state)
            rewritten = rewrite_sql(sql)
            cur = conn.execute(rewritten, params or ())
            rows = cur.fetchmany(8)
            cols = [d[0] for d in cur.description] if cur.description else []
            oids = (self._declared_col_oids(conn, rewritten, cols)
                    if cols else [])
            return cols, rows, oids
        finally:
            conn.close()

    def _check_database(self, state: ConnectionState) -> None:
        if state.db_name not in state.container.list_databases():
            raise UnknownDatabase(
                f'database "{state.wire_name}" does not exist')

    def _prepare_conn(self, conn: sqlite3.Connection,
                      display_name: str) -> None:
        """Register PostgreSQL-compatible scalar functions on a connection."""
        conn.create_function("version", 0, lambda: "PostgreSQL 16.0 (blobsql)")
        conn.create_function("current_database", 0, lambda: display_name)
        conn.create_function("current_schema", 0, lambda: "public")
        conn.create_function("current_setting", 1, _current_setting)
        conn.create_function("pg_encoding_to_char", 1, lambda _e: "UTF8")
        # now() returns the timestamp storage form (int64 µs since the
        # Unix epoch, UTC) so DEFAULT now() and INSERT ... now() land
        # directly in the form the timestamp codecs read. A bare
        # SELECT now() therefore surfaces as int8 - documented gap.
        conn.create_function("now", 0,
                             lambda: int(time.time() * 1000000))
        conn.create_function("statement_timestamp", 0,
                             lambda: int(time.time() * 1000000))
        conn.create_function("transaction_timestamp", 0,
                             lambda: int(time.time() * 1000000))
        # gen_random_uuid() returns the uuid storage form (16 raw bytes).
        conn.create_function("gen_random_uuid", 0,
                             lambda: _uuid.uuid4().bytes)
        conn.create_function("to_regclass", 1,
                             lambda name: _to_regclass(conn, name))
        conn.create_function("split_part", 3, _split_part)
        # Hibernate's PostgreSQL dialect calls length() by its SQL-standard
        # name character_length(); SQLite only knows length().
        conn.create_function("character_length", 1,
                             lambda s: None if s is None else len(s))
        # Array SQL functions (array_length, array_append, pg_arr_contains,
        # arr_json, ...). Lazy import: arraysql imports this module.
        from .arraysql import register_array_functions
        register_array_functions(conn)

    # -- COPY FROM STDIN ----------------------------------------------------------

    def copy_columns(self, state: ConnectionState, table: str,
                     cols: list[str] | None) -> list[str]:
        """Resolve the column list for a COPY (before CopyInResponse)."""
        if cols:
            for c in cols:
                quote_ident(c)
            return cols
        quote_ident(table)
        if state.tx is not None:
            return self._table_columns(state.tx_conn, table)
        reader = Reader(state.container, state.db_name, self._snapdir(state))
        conn = reader.connect()
        self._prepare_conn(conn, state.wire_name)
        try:
            return self._table_columns(conn, table)
        finally:
            conn.close()

    @staticmethod
    def _table_columns(conn: sqlite3.Connection, table: str) -> list[str]:
        rows = conn.execute(
            f"PRAGMA table_info({quote_ident(table)})").fetchall()
        if not rows:
            raise UndefinedTable(f'table "{table}" does not exist')
        return [r[1] for r in rows]

    def execute_copy(self, state: ConnectionState, table: str,
                     columns: list[str], data: bytes) -> int:
        """Insert collected text-format COPY data; returns the row count.

        Runs on the transaction's working copy when a transaction is open
        (no commit - the transaction owns it), otherwise in one autocommit
        write session.
        """
        rows = parse_copy_text(data, len(columns))
        return self.insert_copy_rows(state, table, columns, rows)

    def insert_copy_rows(self, state: ConnectionState, table: str,
                         columns: list[str], rows: list[tuple]) -> int:
        """Insert already-decoded COPY rows (from the text or binary wire
        format); returns the row count. Same transaction/WAL/autocommit
        semantics as execute_copy."""
        quote_ident(table)
        if not rows:
            return 0
        if state.in_tx:
            # COPY is a write: open the transaction's write session on
            # first use (snapshot at first write), then insert on the
            # working copy. The copied rows are not in the statement
            # log, so the transaction becomes non-replayable.
            self._ensure_tx_session(state)
            state.tx_log = None
            self._insert_rows(state.tx_conn, table, columns, rows)
            return len(rows)
        if self.wal:
            self._wal_write(
                state,
                lambda conn: self._insert_rows(conn, table, columns, rows))
            return len(rows)
        with WriteSession(state.container, state.db_name,
                          owner=state.user or None,
                          consistency=self._consistency_for(state),
                          lease_wait=self._lease_wait_for(state)) as session:
            conn = session.connect()
            self._prepare_conn(conn, state.wire_name)
            try:
                self._insert_rows(conn, table, columns, rows)
                conn.commit()
            finally:
                conn.close()
            session.commit()
            return len(rows)

    def copy_column_oids(self, state: ConnectionState, table: str,
                         columns: list[str]) -> list[int]:
        """pg type OID per COPY target column, from the same declared-type
        mapping the catalog emulation reports (pg_attribute.atttypid /
        information_schema), so a client's binary encoding matches what
        the frontend decodes."""
        quote_ident(table)
        for c in columns:
            quote_ident(c)
        if state.tx is not None:
            return self._table_column_oids(state.tx_conn, table, columns)
        reader = Reader(state.container, state.db_name, self._snapdir(state))
        conn = reader.connect()
        self._prepare_conn(conn, state.wire_name)
        try:
            return self._table_column_oids(conn, table, columns)
        finally:
            conn.close()

    @classmethod
    def _table_column_oids(cls, conn: sqlite3.Connection, table: str,
                           columns: list[str]) -> list[int]:
        rows = conn.execute(
            f"PRAGMA table_info({quote_ident(table)})").fetchall()
        if not rows:
            raise UndefinedTable(f'table "{table}" does not exist')
        decls = {r[1].lower(): r[2] for r in rows}
        oids: list[int] = []
        for c in columns:
            if c.lower() not in decls:
                raise UnsupportedStatement(
                    f'column "{c}" of relation "{table}" does not exist')
            typname = _decl_to_typname(decls[c.lower()])
            oids.append(cls._TYPENAME_OID.get(typname, 1700))
        return oids

    @staticmethod
    def _insert_rows(conn: sqlite3.Connection, table: str,
                     columns: list[str], rows: list[tuple]) -> None:
        cols = ", ".join(quote_ident(c) for c in columns)
        placeholders = ", ".join("?" for _ in columns)
        sql = (f"INSERT INTO {quote_ident(table)} ({cols}) "
               f"VALUES ({placeholders})")
        for i in range(0, len(rows), 500):
            conn.executemany(sql, rows[i:i + 500])

    # -- catalog emulation (information_schema / pg_catalog subset) ---------------

    # Matches qualified references (information_schema.x, pg_catalog.x) and
    # unqualified catalog table names (real PostgreSQL resolves those through
    # the implicit pg_catalog search path; DuckDB's postgres extension relies
    # on it). False positives on user tables named pg_* merely trigger a
    # catalog rebuild - harmless.
    _CATALOG_RE = re.compile(
        r"\b(?:information_schema|pg_catalog)\s*\."
        r"|\b(?:pg_namespace|pg_class|pg_attribute|pg_type|pg_description"
        r"|pg_constraint|pg_indexes|pg_settings|pg_database|pg_tables"
        r"|pg_roles|pg_enum|pg_depend|pg_proc)\b", re.I)

    # Unqualified catalog names aliased through TEMP views onto the attached
    # pg_catalog database (TEMP views may reference attached databases).
    _UNQUALIFIED_VIEWS = ("pg_namespace", "pg_class", "pg_attribute", "pg_type",
                          "pg_description", "pg_constraint", "pg_indexes",
                          "pg_settings", "pg_database", "pg_tables", "pg_enum",
                          "pg_roles", "pg_depend", "pg_proc")

    # Base types: (oid, typname) with PostgreSQL's conventional OIDs.
    # Array types use PG's "_"-prefixed typname convention. The first
    # ten arrays have wire codecs (serve/arrays.py, text format);
    # _timestamp/_date/_timestamptz/_numeric arrays are catalog-only
    # until their element codecs land (results fall back to inference,
    # binary COPY refuses loudly - same as their scalar types today).
    _BASE_TYPES = ((16, "bool"), (17, "bytea"), (20, "int8"), (21, "int2"),
                   (23, "int4"), (25, "text"), (700, "float4"), (701, "float8"),
                   (1043, "varchar"), (1082, "date"), (1114, "timestamp"),
                   (1184, "timestamptz"), (1700, "numeric"), (2950, "uuid"),
                   (114, "json"), (3802, "jsonb"),
                   (1000, "_bool"), (1001, "_bytea"), (1005, "_int2"),
                   (1007, "_int4"), (1009, "_text"), (1015, "_varchar"),
                   (1016, "_int8"), (1021, "_float4"), (1022, "_float8"),
                   (2951, "_uuid"), (1115, "_timestamp"), (1182, "_date"),
                   (1185, "_timestamptz"), (1231, "_numeric"))
    _TYPENAME_OID = {name: oid for oid, name in _BASE_TYPES}
    # pg_type.typlen for the emulated catalog (pgjdbc's getMaxNameLength
    # reads it for the 'name' type; -1 = variable length).
    _PG_TYPLEN = {
        "bool": 1, "bytea": -1, "int8": 8, "int2": 2, "int4": 4,
        "text": -1, "float4": 4, "float8": 8, "varchar": -1, "date": 4,
        "timestamp": 8, "timestamptz": 8, "numeric": -1, "uuid": 16,
        "json": -1, "jsonb": -1,
    }
    _TYPENAME_DATA_TYPE = {
        "bool": "boolean", "bytea": "bytea", "int8": "bigint",
        "int2": "smallint", "int4": "integer", "text": "text",
        "float4": "real", "float8": "double precision",
        "varchar": "character varying", "date": "date",
        "timestamp": "timestamp without time zone",
        "timestamptz": "timestamp with time zone", "numeric": "numeric",
        "uuid": "uuid", "json": "json", "jsonb": "jsonb",
        "_bool": "ARRAY", "_bytea": "ARRAY", "_int2": "ARRAY",
        "_int4": "ARRAY", "_int8": "ARRAY", "_text": "ARRAY",
        "_varchar": "ARRAY", "_float4": "ARRAY", "_float8": "ARRAY",
        "_uuid": "ARRAY", "_timestamp": "ARRAY", "_date": "ARRAY",
        "_timestamptz": "ARRAY", "_numeric": "ARRAY",
    }
    # SQLite declared-type substring -> pg typname (checked in order).
    _DECL_TYPES = (("UUID", "uuid"), ("TIMESTAMPTZ", "timestamptz"),
                   ("BOOL", "bool"), ("TIMESTAMP", "timestamp"), ("DATE", "date"),
                   ("INT", "int8"), ("CHAR", "text"), ("CLOB", "text"),
                   ("TEXT", "text"), ("REAL", "float8"), ("FLOA", "float8"),
                   ("DOUB", "float8"), ("BLOB", "bytea"),
                   ("NUMERIC", "numeric"), ("DECIMAL", "numeric"),
                   # JSONB before JSON: "jsonb" contains "json".
                   ("JSONB", "jsonb"), ("JSON", "json"))

    def _prepare_catalog(self, conn: sqlite3.Connection, sql: str,
                         state: ConnectionState) -> None:
        """Build the emulated catalog databases on conn if the query
        references information_schema / pg_catalog objects."""
        if not self._CATALOG_RE.search(sql):
            return
        self._build_catalog(conn, state)

    def _build_catalog(self, conn: sqlite3.Connection,
                       state: ConnectionState) -> None:
        """Attach in-memory catalog databases and fill them from sqlite_master.

        Reader connections are PRAGMA query_only=ON; the catalog lives in
        attached in-memory databases, which must be writable, so query_only
        is lifted for the build and restored afterwards (the main database
        stays read-only via mode=ro regardless).
        """
        (query_only,) = conn.execute("PRAGMA query_only").fetchone()
        if query_only:
            conn.execute("PRAGMA query_only=OFF")
        try:
            self._build_catalog_inner(conn, state)
        finally:
            if query_only:
                conn.execute("PRAGMA query_only=ON")

    def _build_catalog_inner(self, conn: sqlite3.Connection,
                             state: ConnectionState) -> None:
        for schema in ("information_schema", "pg_catalog"):
            try:
                conn.execute(f"ATTACH ':memory:' AS {quote_ident(schema)}")
            except sqlite3.OperationalError:
                pass  # already attached on this connection
        for tbl in ("information_schema.tables", "information_schema.columns",
                    "pg_catalog.pg_tables", "pg_catalog.pg_namespace",
                    "pg_catalog.pg_database", "pg_catalog.pg_class",
                    "pg_catalog.pg_attribute", "pg_catalog.pg_type",
                    "pg_catalog.pg_description", "pg_catalog.pg_constraint",
                    "pg_catalog.pg_indexes", "pg_catalog.pg_settings",
                    "pg_catalog.pg_enum", "pg_catalog.pg_roles",
                    "pg_catalog.pg_depend", "pg_catalog.pg_proc"):
            conn.execute(f"DROP TABLE IF EXISTS {tbl}")
        for view in self._UNQUALIFIED_VIEWS:
            conn.execute(f"DROP VIEW IF EXISTS {quote_ident(view)}")

        conn.execute(
            "CREATE TABLE information_schema.tables ("
            "table_catalog TEXT, table_schema TEXT, table_name TEXT, "
            "table_type TEXT)")
        conn.execute(
            "CREATE TABLE information_schema.columns ("
            "table_catalog TEXT, table_schema TEXT, table_name TEXT, "
            "column_name TEXT, ordinal_position INTEGER, data_type TEXT, "
            "is_nullable TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_tables ("
            "schemaname TEXT, tablename TEXT, tableowner TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_namespace (oid INTEGER, nspname TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_database (oid INTEGER, datname TEXT, "
            "datcollate TEXT, datctype TEXT, encoding INTEGER, "
            "datlocprovider TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_class (oid INTEGER, relname TEXT, "
            "relnamespace INTEGER, relkind TEXT, relpages INTEGER)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_attribute (attrelid INTEGER, "
            "attname TEXT, atttypid INTEGER, atttypmod INTEGER, "
            "attndims INTEGER, attnum INTEGER, attnotnull INTEGER, "
            "atthasdef INTEGER, attisdropped INTEGER, attgenerated TEXT, "
            "attidentity TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_type (oid INTEGER, typname TEXT, "
            "typnamespace INTEGER, typrelid INTEGER, typtype TEXT, "
            "typlen INTEGER, typcategory TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_description (objoid INTEGER, "
            "objsubid INTEGER, description TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_constraint (oid INTEGER, "
            "conrelid INTEGER, contype TEXT, conkey TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_indexes (schemaname TEXT, "
            "tablename TEXT, indexname TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_settings (name TEXT, setting TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_enum (oid INTEGER, enumtypid INTEGER, "
            "enumlabel TEXT, enumsortorder INTEGER)")
        # Flyway's schema-emptiness probe LEFT JOINs pg_depend (extension
        # membership) and UNIONs pg_proc (functions); both stay empty -
        # blobsql has no extensions and no stored functions. pg_roles
        # carries the connecting user (Flyway's rds_superuser probe).
        conn.execute(
            "CREATE TABLE pg_catalog.pg_depend (objid INTEGER, deptype TEXT)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_proc (oid INTEGER, proname TEXT, "
            "pronamespace INTEGER)")
        conn.execute(
            "CREATE TABLE pg_catalog.pg_roles (oid INTEGER, rolname TEXT)")

        objects = conn.execute(
            "SELECT name, type, tbl_name FROM main.sqlite_master "
            "WHERE type IN ('table', 'view', 'index') "
            "AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        tables = [(n, t) for n, t, _tbl in objects if t in ("table", "view")]
        indexes = [(n, tbl) for n, t, tbl in objects if t == "index"]

        tables_rows, columns_rows, pg_tables_rows = [], [], []
        class_rows, attribute_rows, type_rows, index_rows = [], [], [], []
        # typlen feeds pgjdbc's getMaxNameLength (name -> 64); the 'name'
        # type row itself is required by the same query. typcategory feeds
        # Flyway's schema-emptiness probe: composites ('C') and arrays ('A')
        # of user tables do not count as schema content, as in PostgreSQL.
        def _typcategory(typtype: str, typname: str) -> str:
            if typtype == "c":
                return "C"
            return "A" if typname.startswith("_") else "B"

        type_rows.extend((oid, name, 2, 0, "b", self._PG_TYPLEN.get(name, -1),
                          _typcategory("b", name))
                         for oid, name in self._BASE_TYPES)
        type_rows.append((19, "name", 2, 0, "b", 64, "B"))
        for i, (name, obj_type) in enumerate(tables):
            table_oid = 100 + i
            relkind = "v" if obj_type == "view" else "r"
            table_type = "VIEW" if obj_type == "view" else "BASE TABLE"
            tables_rows.append((state.wire_name, "public", name, table_type))
            class_rows.append((table_oid, name, 1, relkind, 0))
            if obj_type == "table":
                pg_tables_rows.append(("public", name, ""))
            # composite row type for the table (pg_type.typtype = 'c')
            type_rows.append((10000 + i, name, 1, table_oid, "c", -1, "C"))
            for pos, col in enumerate(
                    conn.execute(
                        f"PRAGMA main.table_info({quote_ident(name)})"
                    ).fetchall(), start=1):
                # col: (cid, name, decltype, notnull, dflt_value, pk)
                # SQLite reports notnull=0 for INTEGER PRIMARY KEY columns,
                # so primary keys count as NOT NULL via the pk flag.
                not_null = bool(col[3]) or bool(col[5])
                typname = _decl_to_typname(col[2])
                type_oid = self._TYPENAME_OID.get(typname, 1700)
                columns_rows.append((
                    state.wire_name, "public", name, col[1], pos,
                    self._TYPENAME_DATA_TYPE.get(typname, "numeric"),
                    "NO" if not_null else "YES"))
                attribute_rows.append((
                    table_oid, col[1], type_oid, -1, 0, pos,
                    1 if not_null else 0, 0, 0, "", ""))
        for name, tbl in indexes:
            index_rows.append(("public", tbl, name))

        conn.executemany(
            "INSERT INTO information_schema.tables VALUES (?, ?, ?, ?)",
            tables_rows)
        conn.executemany(
            "INSERT INTO information_schema.columns VALUES (?, ?, ?, ?, ?, ?, ?)",
            columns_rows)
        conn.executemany(
            "INSERT INTO pg_catalog.pg_tables VALUES (?, ?, ?)", pg_tables_rows)
        conn.executemany(
            "INSERT INTO pg_catalog.pg_namespace VALUES (?, ?)",
            [(1, "public"), (2, "pg_catalog"), (3, "information_schema")])
        # pg_database lists every database of the connection's container:
        # in instance mode these are the instance's branches (wire names).
        conn.executemany(
            "INSERT INTO pg_catalog.pg_database VALUES (?, ?, 'C', 'C', 6, 'c')",
            [(i + 1, name) for i, name in
             enumerate(self.router.wire_names(state.container))])
        conn.executemany(
            "INSERT INTO pg_catalog.pg_class VALUES (?, ?, ?, ?, ?)",
            class_rows)
        conn.executemany(
            "INSERT INTO pg_catalog.pg_attribute VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            attribute_rows)
        conn.executemany(
            "INSERT INTO pg_catalog.pg_type VALUES (?, ?, ?, ?, ?, ?, ?)",
            type_rows)
        conn.execute("INSERT INTO pg_catalog.pg_roles VALUES (1, ?)",
                     (state.user or "postgres",))
        conn.executemany(
            "INSERT INTO pg_catalog.pg_indexes VALUES (?, ?, ?)", index_rows)
        # pgjdbc's getMaxIndexKeys reads max_index_keys from pg_settings;
        # its getTransactionIsolation reads default_transaction_isolation
        # and raises client-side when the row is missing. Mirror the SHOW
        # GUCs so both query paths agree.
        conn.executemany(
            "INSERT INTO pg_catalog.pg_settings VALUES (?, ?)",
            [("max_index_keys", "32"),
             ("default_transaction_isolation", "read committed"),
             ("transaction_isolation", "read committed"),
             ("server_version", "16.0"),
             ("server_version_num", "160000"),
             ("client_encoding", "UTF8"),
             ("standard_conforming_strings", "on"),
             ("search_path", "public"),
             ("TimeZone", "UTC")])
        # pg_description and pg_constraint stay empty (LEFT JOINed or
        # counted by clients; constraints are answered by serve/jdbcmeta.py).
        for view in self._UNQUALIFIED_VIEWS:
            conn.execute(
                f"CREATE TEMP VIEW {quote_ident(view)} AS "
                f"SELECT * FROM pg_catalog.{quote_ident(view)}")

    def _dispatch(self, state: ConnectionState, sql: str, keyword: str,
                  words: list[str], params: list | None) -> Result:
        """Execute one statement, handling transaction control."""
        if keyword in TX_BEGIN:
            self.begin_tx(state)
            return Result(tag="BEGIN", keyword=keyword)
        if keyword in TX_COMMIT:
            from . import jdbcmeta
            jdbcmeta.release_xact_locks(state)
            return Result(tag=self.commit_tx(state), keyword=keyword)
        if keyword == "ROLLBACK" and (len(words) < 2 or words[1] != "TO"):
            from . import jdbcmeta
            jdbcmeta.release_xact_locks(state)
            return Result(tag=self.abort_tx(state), keyword=keyword)
        if state.tx_failed:
            raise TransactionAborted(
                "current transaction is aborted, commands ignored until "
                "end of transaction block")
        if keyword in ("SET", "SHOW", "RESET"):
            return self._handle_guc(state, sql, keyword)
        if keyword == "DISCARD":
            if state.in_tx:
                raise DuplicateTransaction(
                    "DISCARD ALL cannot run inside a transaction block")
            return Result(tag="DISCARD ALL", keyword=keyword)
        if keyword in ("SAVEPOINT", "RELEASE") or (
                keyword == "ROLLBACK" and len(words) >= 2 and words[1] == "TO"):
            if not state.in_tx:
                raise NoTransaction(
                    "SAVEPOINT can only be used in transaction blocks")
            # Savepoints need the working copy; opening it here takes
            # the write lease even if no write has happened yet.
            self._ensure_tx_session(state)
            return self._run_one(state.tx_conn, sql, keyword, params,
                                 state=state)
        if state.tx is not None:
            return self._run_one(state.tx_conn, sql, keyword, params,
                                 state=state)
        if state.in_tx:
            # Lazy transaction without a write session yet: reads run on
            # a fresh reader snapshot (read committed); the first write
            # opens the session (lease + snapshot) and runs on it.
            if keyword in READ_KEYWORDS:
                return self._execute_read(state, [sql], [keyword],
                                          [params])[0]
            self._ensure_tx_session(state)
            return self._run_one(state.tx_conn, sql, keyword, params,
                                 state=state)
        if keyword in READ_KEYWORDS:
            return self._execute_read(state, [sql], [keyword], [params])[0]
        return self._execute_write(state, [sql], [keyword], [params])[0]

    def _execute_read(self, state: ConnectionState, statements: list[str],
                      keywords: list[str], params_list: list) -> list[Result]:
        reader = Reader(state.container, state.db_name, self._snapdir(state))
        conn = reader.connect()
        self._prepare_conn(conn, state.wire_name)
        try:
            return [self._run_one(conn, s, kw, p, state=state)
                    for s, kw, p in zip(statements, keywords, params_list)]
        finally:
            conn.close()

    def _execute_write(self, state: ConnectionState, statements: list[str],
                       keywords: list[str], params_list: list) -> list[Result]:
        # consistency comes from the connection's synchronous_commit GUC
        # (default "on" -> "strong": a committed write is visible to a
        # fresh poll before the commit returns, so the next connection
        # sees it - read-your-writes across connections).
        if self.wal:
            # WAL mode: one WAL entry per batch, appended optimistically
            # (delta entry against the effective-state snapshot, so a
            # concurrent writer is detected instead of clobbered).
            return self._wal_write(
                state,
                lambda conn: [self._run_one(conn, s, kw, p, state=state)
                              for s, kw, p in zip(statements, keywords,
                                                  params_list)])
        with WriteSession(state.container, state.db_name,
                          owner=state.user or None,
                          consistency=self._consistency_for(state),
                          lease_wait=self._lease_wait_for(state)) as session:
            conn = session.connect()
            self._prepare_conn(conn, state.wire_name)
            try:
                results = [self._run_one(conn, s, kw, p, state=state)
                           for s, kw, p in zip(statements, keywords, params_list)]
                conn.commit()
            finally:
                conn.close()
            session.commit()
            return results

    def _declared_col_oids(self, conn: sqlite3.Connection, sql: str,
                           columns: list[str]) -> list[int | None]:
        """Best-effort per-column pg OIDs from declared column types.

        Resolves simple single-table SELECTs (``SELECT *`` / ``col`` /
        ``t.col`` / ``col AS alias`` ``FROM t [WHERE ...]``) against
        PRAGMA table_info; any other shape (expressions, joins,
        subqueries, CTEs) yields None entries so the frontend falls back
        to value inference for those columns.
        """
        none: list[int | None] = [None] * len(columns)

        def q(name: str) -> str:
            return '"' + name.replace('"', '""') + '"'

        s = _strip_leading_comments(sql)
        m = re.match(r"(?is)^\s*SELECT\s+(?:DISTINCT\s+|ALL\s+)?", s)
        if not m:
            return none
        rest = s[m.end():]
        fi = _top_level_keyword_pos(rest, "FROM")
        if fi < 0:
            return none
        select_list, from_rest = rest[:fi], rest[fi + 4:]
        tm = _TABLE_REF_RE.match(from_rest)
        if not tm:
            return none
        tail = from_rest[tm.end():]
        # an optional table alias may follow; then only clause keywords
        alias = re.match(rf"^\s+{_IDENT_RE_SRC}", tail)
        if alias and not _FROM_TAIL_OK_RE.match(tail):
            tail = tail[alias.end():]
        if not _FROM_TAIL_OK_RE.match(tail):
            return none
        table = _unquote_ident(tm.group(2) or tm.group(1))
        schema = (_unquote_ident(tm.group(1)) if tm.group(2) else None)
        try:
            if schema:
                pragma = f"PRAGMA {q(schema)}.table_info({q(table)})"
            else:
                pragma = f"PRAGMA table_info({q(table)})"
            info = conn.execute(pragma).fetchall()
        except sqlite3.Error:
            return none
        if not info:
            return none
        decls = {row[1].lower(): row[2] for row in info}
        order = [row[1] for row in info]
        sources: list[str | None] = []
        for item in _split_top_level(select_list):
            item = item.strip()
            if not item:
                return none
            if item == "*" or re.fullmatch(
                    rf"{_IDENT_RE_SRC}\s*\.\s*\*", item):
                sources.extend(order)
                continue
            cm = _COLUMN_REF_RE.match(item)
            if not cm:
                sources.append(None)  # expression: value-inference fallback
                continue
            sources.append(_unquote_ident(cm.group(1)))
        if len(sources) != len(columns):
            return none
        out: list[int | None] = []
        for src in sources:
            if src is None:
                out.append(None)
                continue
            decl = decls.get(src.lower())
            out.append(_decl_to_oid(decl) if decl is not None else None)
        return out

    def _run_one(self, conn: sqlite3.Connection, stmt: str, keyword: str,
                 params: list | None = None,
                 state: ConnectionState | None = None) -> Result:
        # pgjdbc / Unity Catalog metadata and lock shapes that SQLite
        # cannot execute are answered in the ephemeral process from the
        # same database (docs/unity-catalog-pgwire.md, phase 2).
        from . import jdbcmeta
        kind = jdbcmeta.match(stmt)
        if kind is not None:
            holder = state if state is not None else conn
            catalog = state.wire_name if state is not None else ""
            cols, rows, oids = jdbcmeta.answer(
                kind, conn, stmt, params or [], catalog, holder)
            return Result(columns=cols, rows=rows, col_oids=oids,
                          tag=f"SELECT {len(rows)}", keyword="SELECT")
        if (state is not None and state.tx is not None
                and conn is state.tx_conn and not state.tx_replaying
                and state.tx_log is not None
                and keyword not in READ_KEYWORDS):
            # Record the write for commit-time replay (commit_tx): the
            # statement log re-executes on a fresh snapshot when the
            # COMMIT loses a concurrent-update race. Intercepted metadata
            # shapes returned above are reads and are not recorded.
            state.tx_log.append(
                (stmt, list(params) if params is not None else None))
        if keyword == "ALTER":
            # ALTER COLUMN TYPE / ADD CONSTRAINT / DROP CONSTRAINT:
            # emulated by a table rebuild (serve/altersql.py).
            from . import altersql
            if altersql.try_alter(conn, stmt):
                return Result(tag="ALTER TABLE", keyword=keyword)
        if state is not None:
            self._prepare_catalog(conn, stmt, state)
        rewritten = rewrite_sql(stmt)
        cur = conn.execute(rewritten,
                           params if params is not None else ())
        rows = cur.fetchall() if cur.description else []
        columns = [d[0] for d in cur.description] if cur.description else []
        col_oids = (self._declared_col_oids(conn, rewritten, columns)
                    if columns else [])
        return Result(columns=columns, rows=rows, col_oids=col_oids,
                      tag=self._tag(stmt, keyword, cur, rows),
                      rowcount=cur.rowcount, keyword=keyword)

    @staticmethod
    def _tag(stmt: str, keyword: str, cur: sqlite3.Cursor,
             rows: list[tuple]) -> str:
        if keyword in ("SELECT", "WITH", "VALUES", "EXPLAIN"):
            return f"SELECT {len(rows)}"
        if keyword == "INSERT":
            return f"INSERT 0 {max(cur.rowcount, 0)}"
        if keyword in ("UPDATE", "DELETE"):
            return f"{keyword} {max(cur.rowcount, 0)}"
        if keyword in ("CREATE", "DROP", "ALTER"):
            words = lead_words(stmt, 2)
            return " ".join(words) if words else keyword
        return keyword


class WalApplier:
    """Background serverless applier for WAL-mode frontends.

    On a fixed interval, folds every known database's pending WAL entries
    into the manifest (one lease + one manifest CAS commit per non-empty
    database). Stateless and crash-safe: :meth:`Container.apply_wal`
    re-reads everything from storage on each tick, so if the process dies
    the entries simply stay pending - readers still see them via WAL-tail
    folding, and the next tick (this thread, another process, or the
    ``blobsql apply`` CLI) folds them. Databases with no pending entries
    are skipped without taking a lease.
    """

    def __init__(self, backend: Backend, interval: float = 2.0,
                 lease_ttl: float = DEFAULT_LEASE_TTL):
        if interval <= 0:
            raise ValueError("wal apply interval must be positive")
        self.backend = backend
        self.interval = interval
        self.lease_ttl = lease_ttl
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def tick(self) -> dict:
        """One applier pass over every known database; returns stats.

        ``skipped`` is the tombstone count for this tick - the smoke signal
        for guard rejections (see docs/wal-sync-mode.md); a sustained
        nonzero rate means bases are going stale under your workload.
        """
        stats = {"databases": 0, "applied": 0, "skipped": 0, "errors": 0}
        for container in self.backend.router.containers():
            try:
                container.refresh_if_changed()
                db_names = container.list_databases()
            except Exception:
                stats["errors"] += 1
                traceback.print_exc()
                continue
            for db_name in db_names:
                stats["databases"] += 1
                try:
                    if not container.wal_pending(db_name):
                        continue  # idle: no lease taken
                    result = container.apply_wal(db_name,
                                                 lease_ttl=self.lease_ttl)
                    stats["applied"] += result.get("applied", 0)
                    stats["skipped"] += result.get("skipped", 0)
                except LeaseError:
                    pass  # another applier holds the lease; next tick
                except Exception:
                    stats["errors"] += 1
                    traceback.print_exc()
        return stats

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            self.tick()

    def start(self) -> None:
        if self._thread is None:
            self._thread = threading.Thread(target=self._run, daemon=True)
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None


class Server:
    """Generic threaded TCP server for wire frontends.

    handler_cls: callable ``(sock, backend) -> handler`` where handler has
    a ``run()`` method implementing the frontend's handshake and message
    loop. One thread per connection; handler threads are daemons.
    """

    def __init__(self, backend: Backend, handler_cls,
                 host: str = "127.0.0.1", port: int = 5432):
        self.backend = backend
        self.handler_cls = handler_cls
        self.host = host
        self.port = port
        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> int:
        """Bind, listen and accept connections on a daemon thread.

        Returns the bound port (useful with port=0).
        """
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, self.port))
        self._sock.listen(64)
        self._sock.settimeout(0.5)
        self.port = self._sock.getsockname()[1]
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()
        return self.port

    def serve_forever(self) -> None:
        """Bind and accept in the calling thread until interrupted (CLI)."""
        self.start()
        try:
            while not self._stop.wait(0.5):
                pass
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break  # socket closed by stop()
            threading.Thread(target=self._run_handler, args=(conn,),
                             daemon=True).start()

    def _run_handler(self, conn: socket.socket) -> None:
        try:
            self.handler_cls(conn, self.backend).run()
        except Exception:
            traceback.print_exc()
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def stop(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None
