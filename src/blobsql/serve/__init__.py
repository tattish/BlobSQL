"""Wire-protocol frontends for blobsql.

A frontend serves blobsql databases over a network wire protocol so standard
clients can connect. Frontends are strictly additive: the SQLite CLI and
Python API are unchanged, and every write still goes through the normal
serverless writer path (lease -> local SQLite -> block upload -> atomic
manifest CAS on the object store). Durability therefore stays entirely a
property of the storage backend - a frontend process holds no authoritative
state, so it can be killed at any moment without losing committed data.

The core is dialect-agnostic so further frontends (MongoDB wire protocol,
...) can be added without touching the execution engine:

* :class:`Backend` maps a client-visible database name to a blobsql
  database, holds the auth configuration, and executes SQL through the
  existing reader/writer paths. Every frontend shares one Backend.
* :class:`ConnectionState` is the per-connection transaction context
  shared by the simple and extended protocol paths.
* :class:`Server` is a generic threaded TCP server. A frontend only
  supplies a handler class ``handler(sock, backend)`` with a ``run()``
  method implementing its handshake and message loop.

Current frontends:

* :mod:`blobsql.serve.pgwire` - PostgreSQL wire protocol v3 (simple and
  extended query protocols, explicit transactions, COPY FROM STDIN).
"""

from __future__ import annotations

import hmac
import re
import socket
import sqlite3
import threading
import traceback
from dataclasses import dataclass, field

from ..engine import Container
from ..reader import Reader
from ..writer import WriteSession

# Statements whose first keyword is one of these run on the read path (no
# lease, snapshot cache). Everything else runs on the write path. WITH is
# treated as read: writable CTEs (WITH ... INSERT/UPDATE/DELETE) are not
# supported by the frontends yet and fail on the read-only connection with
# a clear error rather than silently taking a write lease.
READ_KEYWORDS = {"SELECT", "WITH", "EXPLAIN", "VALUES"}

TX_BEGIN = {"BEGIN", "START"}
TX_COMMIT = {"COMMIT", "END"}
TX_KEYWORDS = TX_BEGIN | TX_COMMIT | {"ROLLBACK", "SAVEPOINT", "RELEASE"}

# Single-writer topology (Saman control planes are single machines): a
# connection may hold the write lease for a whole BEGIN..COMMIT span, so
# explicit-transaction sessions get a generous TTL instead of contention
# handling.
TX_LEASE_TTL = 3600.0


class ServeError(Exception):
    """Base class for errors carrying a PostgreSQL SQLSTATE code."""

    sqlstate = "XX000"


class UnsupportedStatement(ServeError):
    sqlstate = "0A000"


class UnknownDatabase(ServeError):
    sqlstate = "3D000"


class TransactionAborted(ServeError):
    """Statement inside a failed transaction."""

    sqlstate = "25P02"


class DuplicateTransaction(ServeError):
    sqlstate = "25001"


class NoTransaction(ServeError):
    sqlstate = "25P01"


@dataclass
class Result:
    """One statement's outcome, in dialect-agnostic form.

    columns: column names (empty for statements returning no rows).
    rows: result rows as Python values (sqlite3 types).
    tag: command tag, e.g. "SELECT 3" / "INSERT 0 1" / "CREATE TABLE".
    rowcount: sqlite3 cursor rowcount (-1 when not applicable).
    keyword: first keyword of the statement, uppercased.
    """

    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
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
    r"^\s*COPY\s+(\S+?)(?:\s*\(([^)]*)\))?\s+FROM\s+STDIN\b", re.I | re.S)


def parse_copy_from_stdin(sql: str) -> tuple[str, list[str] | None] | None:
    """If sql is a COPY <table> [(cols)] FROM STDIN, return (table, cols).

    Schema-qualified names keep only the table part if the schema is
    "public"; other schemas are rejected (schema mapping is a later phase).
    Returns None if the statement is not a COPY FROM STDIN.
    """
    m = _COPY_FROM_STDIN.match(_strip_leading_comments(sql))
    if not m:
        return None
    table = m.group(1).strip().strip('"')
    if "." in table:
        schema, _, table = table.partition(".")
        if schema.strip('"').lower() != "public":
            raise UnsupportedStatement(
                f"schema-qualified COPY is not supported yet: {m.group(1)}")
    cols = None
    if m.group(2):
        cols = [c.strip().strip('"') for c in m.group(2).split(",")]
    return table, cols


class ConnectionState:
    """Per-connection state shared by the simple and extended protocol paths.

    Holds the explicit transaction (if any): one WriteSession whose lease
    is held for the whole BEGIN..COMMIT span, plus its working-copy
    connection. Dropping the connection rolls the transaction back.
    """

    def __init__(self, backend: "Backend", db_name: str, user: str):
        self.backend = backend
        self.db_name = db_name
        self.user = user
        self.tx: WriteSession | None = None
        self.tx_conn: sqlite3.Connection | None = None
        self.tx_failed = False

    @property
    def in_tx(self) -> bool:
        return self.tx is not None

    def status(self) -> bytes:
        """ReadyForQuery status byte: I idle, T in transaction, E failed."""
        if self.tx_failed:
            return b"E"
        return b"T" if self.in_tx else b"I"

    def close(self) -> None:
        """Roll back any open transaction (connection drop = rollback)."""
        if self.in_tx:
            self.backend.abort_tx(self)


class Backend:
    """Dialect-agnostic execution backend shared by all wire frontends.

    container: an open :class:`blobsql.engine.Container`. It must have a
    block cache (readers materialize snapshots through it).
    snapshot_dir: directory for materialized read snapshots (shared by all
    connections; snapshot files are content-addressed by version).
    auth: "trust" (no password), "password" (cleartext) or "md5".
    users: mapping of user name -> password for password/md5 auth.
    default_password: password accepted for any user not in ``users``
    (used when the operator configures one shared password).
    """

    def __init__(self, container: Container, snapshot_dir: str,
                 auth: str = "trust", users: dict[str, str] | None = None,
                 default_password: str | None = None):
        if container.cache is None:
            raise ValueError("serve Backend requires a Container with a block cache")
        if auth not in ("trust", "password", "md5"):
            raise ValueError(f"unknown auth mode: {auth!r}")
        self.container = container
        self.snapshot_dir = snapshot_dir
        self.auth = auth
        self.users = users or {}
        self.default_password = default_password

    # -- identity / catalog ----------------------------------------------------

    def list_databases(self) -> list[str]:
        return self.container.list_databases()

    def has_database(self, name: str) -> bool:
        return name in self.container.list_databases()

    def password_for(self, user: str) -> str | None:
        """Stored password for a user (None if unknown and no default)."""
        if user in self.users:
            return self.users[user]
        return self.default_password

    def check_password(self, user: str, password: str) -> bool:
        if self.auth == "trust":
            return True
        expected = self.password_for(user)
        if expected is None:
            return False
        return hmac.compare_digest(expected, password)

    # -- transactions ------------------------------------------------------------

    def begin_tx(self, state: ConnectionState) -> None:
        if state.in_tx:
            raise DuplicateTransaction(
                "there is already a transaction in progress")
        session = WriteSession(self.container, state.db_name,
                               owner=state.user or None,
                               consistency="strong",
                               lease_ttl=TX_LEASE_TTL)
        session.__enter__()
        state.tx = session
        state.tx_conn = session.connect()
        state.tx_failed = False

    def commit_tx(self, state: ConnectionState) -> str:
        """Commit the explicit transaction; returns the command tag.

        COMMIT outside a transaction is a no-op (PostgreSQL warns; we stay
        silent). COMMIT inside a failed transaction rolls back and reports
        "ROLLBACK", as PostgreSQL does.
        """
        if not state.in_tx:
            return "COMMIT"
        session, conn = state.tx, state.tx_conn
        failed = state.tx_failed
        state.tx = None
        state.tx_conn = None
        state.tx_failed = False
        if failed:
            try:
                conn.close()
            except Exception:
                pass
            session.abort()
            return "ROLLBACK"
        try:
            conn.commit()
            conn.close()
            session.commit()
            session.__exit__(None, None, None)
            return "COMMIT"
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            session.abort()
            raise

    def abort_tx(self, state: ConnectionState) -> str:
        """Roll back the explicit transaction; returns the command tag."""
        if not state.in_tx:
            return "ROLLBACK"
        session, conn = state.tx, state.tx_conn
        state.tx = None
        state.tx_conn = None
        state.tx_failed = False
        try:
            conn.close()
        except Exception:
            pass
        session.abort()
        return "ROLLBACK"

    # -- execution -------------------------------------------------------------

    def execute_batch(self, state: ConnectionState, sql: str) -> list[Result]:
        """Execute a simple-protocol query string (possibly multi-statement).

        Without transaction-control keywords the whole batch keeps the
        phase-1 semantics: all-read batches run on the read path, anything
        containing a write runs as ONE implicit transaction (a single
        serverless write session, one atomic manifest commit). With
        transaction-control keywords (or inside an explicit transaction)
        statements are dispatched one by one.
        """
        self._check_database(state.db_name)
        statements = split_statements(sql)
        if not statements:
            return []
        keywords = [first_keyword(s) for s in statements]
        words = [lead_words(s, 2) for s in statements]
        if any(kw in TX_KEYWORDS for kw in keywords):
            return [self._dispatch(state, s, kw, w, None)
                    for s, kw, w in zip(statements, keywords, words)]
        if state.tx_failed:
            raise TransactionAborted(
                "current transaction is aborted, commands ignored until "
                "end of transaction block")
        if state.in_tx:
            return [self._run_one(state.tx_conn, s, kw)
                    for s, kw in zip(statements, keywords)]
        if all(kw in READ_KEYWORDS for kw in keywords):
            return self._execute_read(state.db_name, statements, keywords,
                                      [None] * len(statements))
        return self._execute_write(state.db_name, state.user, statements,
                                   keywords, [None] * len(statements))

    def execute_one(self, state: ConnectionState, sql: str,
                    params: list | None = None) -> list[Result]:
        """Execute a single statement (extended-protocol Execute).

        sql is the translated statement (? placeholders); params are aligned
        with the placeholders. Autocommit unless an explicit transaction is
        open on the connection.
        """
        self._check_database(state.db_name)
        keyword = first_keyword(sql)
        words = lead_words(sql, 2)
        return [self._dispatch(state, sql, keyword, words, params)]

    def describe(self, state: ConnectionState, sql: str,
                 params: list | None = None) -> tuple[list[str], list[tuple]] | None:
        """Learn a read statement's result columns by executing it.

        Returns (column names, sample rows for type inference), or None for
        write-classified statements (the frontend answers NoData). Runs on
        the transaction's working copy when a transaction is open, so
        uncommitted writes are visible.
        """
        if first_keyword(sql) not in READ_KEYWORDS:
            return None
        if state.in_tx:
            cur = state.tx_conn.execute(sql, params or ())
            rows = cur.fetchmany(8)
            cols = [d[0] for d in cur.description] if cur.description else []
            return cols, rows
        reader = Reader(self.container, state.db_name, self.snapshot_dir)
        conn = reader.connect()
        try:
            cur = conn.execute(sql, params or ())
            rows = cur.fetchmany(8)
            cols = [d[0] for d in cur.description] if cur.description else []
            return cols, rows
        finally:
            conn.close()

    def _check_database(self, db_name: str) -> None:
        if not self.has_database(db_name):
            raise UnknownDatabase(f'database "{db_name}" does not exist')

    def _dispatch(self, state: ConnectionState, sql: str, keyword: str,
                  words: list[str], params: list | None) -> Result:
        """Execute one statement, handling transaction control."""
        if keyword in TX_BEGIN:
            self.begin_tx(state)
            return Result(tag="BEGIN", keyword=keyword)
        if keyword in TX_COMMIT:
            return Result(tag=self.commit_tx(state), keyword=keyword)
        if keyword == "ROLLBACK" and (len(words) < 2 or words[1] != "TO"):
            return Result(tag=self.abort_tx(state), keyword=keyword)
        if state.tx_failed:
            raise TransactionAborted(
                "current transaction is aborted, commands ignored until "
                "end of transaction block")
        if keyword in ("SAVEPOINT", "RELEASE") or (
                keyword == "ROLLBACK" and len(words) >= 2 and words[1] == "TO"):
            if not state.in_tx:
                raise NoTransaction(
                    "SAVEPOINT can only be used in transaction blocks")
            return self._run_one(state.tx_conn, sql, keyword, params)
        if state.in_tx:
            return self._run_one(state.tx_conn, sql, keyword, params)
        if keyword in READ_KEYWORDS:
            return self._execute_read(state.db_name, [sql], [keyword],
                                      [params])[0]
        return self._execute_write(state.db_name, state.user, [sql],
                                   [keyword], [params])[0]

    def _execute_read(self, db_name: str, statements: list[str],
                      keywords: list[str], params_list: list) -> list[Result]:
        reader = Reader(self.container, db_name, self.snapshot_dir)
        conn = reader.connect()
        try:
            return [self._run_one(conn, s, kw, p)
                    for s, kw, p in zip(statements, keywords, params_list)]
        finally:
            conn.close()

    def _execute_write(self, db_name: str, user: str, statements: list[str],
                       keywords: list[str], params_list: list) -> list[Result]:
        # consistency="strong": a committed write is visible to a fresh
        # poll before the commit returns, so the next connection sees it
        # (read-your-writes across connections).
        with WriteSession(self.container, db_name, owner=user or None,
                          consistency="strong") as session:
            conn = session.connect()
            try:
                results = [self._run_one(conn, s, kw, p)
                           for s, kw, p in zip(statements, keywords, params_list)]
                conn.commit()
            finally:
                conn.close()
            session.commit()
            return results

    def _run_one(self, conn: sqlite3.Connection, stmt: str, keyword: str,
                 params: list | None = None) -> Result:
        cur = conn.execute(stmt, params if params is not None else ())
        rows = cur.fetchall() if cur.description else []
        columns = [d[0] for d in cur.description] if cur.description else []
        return Result(columns=columns, rows=rows,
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
