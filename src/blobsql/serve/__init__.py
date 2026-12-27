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
* :class:`Server` is a generic threaded TCP server. A frontend only
  supplies a handler class ``handler(sock, backend)`` with a ``run()``
  method implementing its handshake and message loop.

Current frontends:

* :mod:`blobsql.serve.pgwire` - PostgreSQL wire protocol v3, simple query
  protocol (extended protocol, explicit transactions and COPY are planned).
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

# Transaction control is rejected until frontends grow real transaction
# support (a connection-held write session spanning statements).
TX_KEYWORDS = {"BEGIN", "START", "COMMIT", "END", "ROLLBACK", "SAVEPOINT",
               "RELEASE"}


class UnsupportedStatement(Exception):
    """A statement the frontends cannot serve yet."""


class UnknownDatabase(Exception):
    """The client asked for a database name the container does not hold."""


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

    # -- execution -------------------------------------------------------------

    def execute(self, db_name: str, user: str, sql: str) -> list[Result]:
        """Execute a (possibly multi-statement) query string.

        All-read strings run on the read path (no lease, snapshot cache).
        Anything containing a write runs as ONE implicit transaction on the
        write path: a single serverless write session with one atomic
        manifest commit - matching simple-protocol semantics where a
        multi-statement query is one implicit transaction block (all or
        nothing). Raises on the first failing statement; nothing is
        committed then.
        """
        if not self.has_database(db_name):
            raise UnknownDatabase(db_name)
        statements = split_statements(sql)
        if not statements:
            return []
        keywords = [first_keyword(s) for s in statements]
        for kw in keywords:
            if kw in TX_KEYWORDS:
                raise UnsupportedStatement(
                    f"explicit transactions are not supported yet ({kw}); "
                    "run single statements in autocommit mode")
        if all(kw in READ_KEYWORDS for kw in keywords):
            return self._execute_read(db_name, statements, keywords)
        return self._execute_write(db_name, user, statements, keywords)

    def _execute_read(self, db_name: str, statements: list[str],
                      keywords: list[str]) -> list[Result]:
        reader = Reader(self.container, db_name, self.snapshot_dir)
        conn = reader.connect()
        try:
            return [self._run_one(conn, s, kw)
                    for s, kw in zip(statements, keywords)]
        finally:
            conn.close()

    def _execute_write(self, db_name: str, user: str, statements: list[str],
                       keywords: list[str]) -> list[Result]:
        # consistency="strong": a committed write is visible to a fresh
        # poll before the commit returns, so the next connection sees it
        # (read-your-writes across connections).
        with WriteSession(self.container, db_name, owner=user or None,
                          consistency="strong") as session:
            conn = session.connect()
            try:
                results = [self._run_one(conn, s, kw)
                           for s, kw in zip(statements, keywords)]
                conn.commit()
            finally:
                conn.close()
            session.commit()
            return results

    def _run_one(self, conn: sqlite3.Connection, stmt: str,
                 keyword: str) -> Result:
        cur = conn.execute(stmt)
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
