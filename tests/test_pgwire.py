"""Tests for the PostgreSQL wire frontend (blobsql.serve.pgwire).

Stdlib-only: a minimal PostgreSQL client speaks the simple and extended
query protocols directly over a socket, so no psycopg dependency is needed.
The tests also verify the durability property: writes committed through the
server are readable straight from the container (bypassing the server),
proving the server holds no authoritative state.
"""

import hashlib
import socket
import sqlite3
import struct

import pytest

from blobsql.backends import FileSystemBackend
from blobsql.cache import BlockCache
from blobsql.engine import Container
from blobsql.reader import Reader
from blobsql.serve import Backend, Server
from blobsql.serve.pgwire import (OID_BYTEA, OID_FLOAT8, OID_INT8, OID_TEXT,
                                  PGHandler)

SSL_REQUEST = 80877103
PROTO_V3 = 196608


class PgError(Exception):
    def __init__(self, code, message):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


class PGClient:
    """Minimal PostgreSQL client (simple + extended protocols) for tests."""

    def __init__(self, port, user="test", database="testdb", password=None,
                 host="127.0.0.1", ssl_first=True):
        self.sock = socket.create_connection((host, port), timeout=15)
        self.last_status = b"I"
        self._startup(user, database, password, ssl_first)

    # -- framing --------------------------------------------------------------

    def _read_exactly(self, n):
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise EOFError("server closed connection")
            buf += chunk
        return buf

    def _read_message(self):
        header = self._read_exactly(5)
        mtype = header[:1]
        (length,) = struct.unpack("!I", header[1:5])
        payload = self._read_exactly(length - 4) if length > 4 else b""
        return mtype, payload

    def _send_msg(self, mtype, payload):
        self.sock.sendall(mtype + struct.pack("!I", len(payload) + 4) + payload)

    @staticmethod
    def _parse_error(payload):
        fields = {}
        for part in payload.split(b"\x00"):
            if part:
                fields[chr(part[0])] = part[1:].decode("utf-8", "replace")
        return fields.get("C", "?"), fields.get("M", "?")

    # -- startup / auth ---------------------------------------------------------

    def _startup(self, user, database, password, ssl_first):
        if ssl_first:
            # like psql/psycopg: ask for SSL, expect refusal
            self.sock.sendall(struct.pack("!II", 8, SSL_REQUEST))
            resp = self._read_exactly(1)
            assert resp == b"N", f"expected SSL refusal, got {resp!r}"
        params = (b"user\x00" + user.encode() + b"\x00"
                  b"database\x00" + database.encode() + b"\x00\x00")
        body = struct.pack("!I", PROTO_V3) + params
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        while True:
            mtype, payload = self._read_message()
            if mtype == b"R":
                (code,) = struct.unpack("!I", payload[:4])
                if code == 0:
                    continue  # AuthenticationOk; more startup messages follow
                if code == 3:  # cleartext password request
                    assert password is not None, "server asked for a password"
                    self._send_msg(b"p", password.encode() + b"\x00")
                elif code == 5:  # MD5 password request
                    assert password is not None, "server asked for a password"
                    salt = payload[4:8]
                    inner = hashlib.md5((password + user).encode()).hexdigest()
                    outer = hashlib.md5(inner.encode() + salt).hexdigest()
                    self._send_msg(b"p", b"md5" + outer.encode() + b"\x00")
                else:
                    raise AssertionError(f"unexpected auth request {code}")
            elif mtype == b"E":
                raise PgError(*self._parse_error(payload))
            elif mtype == b"Z":
                self.last_status = payload[:1]
                return  # ReadyForQuery: startup complete
            # ParameterStatus (S) and BackendKeyData (K) are ignored

    # -- message collection -------------------------------------------------------

    def _collect_until_ready(self):
        """Read messages until ReadyForQuery; raise a stored error after it.

        Returns (columns, rows, tag). columns: list of (name, type_oid);
        rows: raw text-format byte values (None for SQL NULL).
        """
        columns, rows, tag = [], [], None
        error = None
        while True:
            mtype, payload = self._read_message()
            if mtype == b"T":
                (n,) = struct.unpack("!h", payload[:2])
                off = 2
                cols = []
                for _ in range(n):
                    end = payload.index(b"\x00", off)
                    name = payload[off:end].decode()
                    off = end + 1
                    (type_oid,) = struct.unpack("!I", payload[off + 6:off + 10])
                    off += 18  # table oid(4) attnum(2) type oid(4) typlen(2) typmod(4) format(2)
                    cols.append((name, type_oid))
                columns = cols
            elif mtype == b"D":
                (n,) = struct.unpack("!h", payload[:2])
                off = 2
                row = []
                for _ in range(n):
                    (length,) = struct.unpack("!i", payload[off:off + 4])
                    off += 4
                    if length == -1:
                        row.append(None)
                    else:
                        row.append(payload[off:off + length])
                        off += length
                rows.append(row)
            elif mtype == b"C":
                tag = payload.rstrip(b"\x00").decode()
            elif mtype == b"I":
                tag = ""  # EmptyQueryResponse
            elif mtype == b"E":
                error = PgError(*self._parse_error(payload))
            elif mtype == b"Z":
                self.last_status = payload[:1]
                if error is not None:
                    raise error
                return columns, rows, tag
            # ParseComplete/BindComplete/CloseComplete/NoData/ParameterDescription
            # are ignored here

    # -- queries -----------------------------------------------------------------

    def query(self, sql):
        """Simple-protocol query; returns (columns, rows, tag)."""
        self._send_msg(b"Q", sql.encode() + b"\x00")
        return self._collect_until_ready()

    def execute_extended(self, sql, params=(), param_oids=None):
        """Extended protocol: Parse/Bind/Describe(portal)/Execute/Sync.

        params are sent in text format; param_oids declares their types
        (0 = unspecified). Returns (columns, rows, tag).
        """
        param_oids = list(param_oids or [0] * len(params))
        parse = (b"\x00" + sql.encode() + b"\x00"
                 + struct.pack("!h", len(param_oids))
                 + b"".join(struct.pack("!I", o) for o in param_oids))
        self._send_msg(b"P", parse)
        bind = b"\x00\x00"  # unnamed portal -> unnamed statement
        bind += struct.pack("!h", 0)  # param formats: none = all text
        bind += struct.pack("!h", len(params))
        for v in params:
            if v is None:
                bind += struct.pack("!i", -1)
            else:
                b = v if isinstance(v, bytes) else str(v).encode()
                bind += struct.pack("!i", len(b)) + b
        bind += struct.pack("!h", 0)  # result formats: none = all text
        self._send_msg(b"B", bind)
        self._send_msg(b"D", b"P\x00")  # Describe portal
        self._send_msg(b"E", b"\x00" + struct.pack("!i", 0))  # Execute
        self._send_msg(b"S", b"")  # Sync
        return self._collect_until_ready()

    def close(self, terminate=True):
        if terminate:
            try:
                self._send_msg(b"X", b"")
            except OSError:
                pass
        self.sock.close()


def decode_rows(columns, rows):
    """Decode raw text-format values according to the column type OIDs."""
    out = []
    for row in rows:
        decoded = []
        for (_name, oid), value in zip(columns, row):
            if value is None:
                decoded.append(None)
            elif oid == OID_INT8:
                decoded.append(int(value))
            elif oid == OID_FLOAT8:
                decoded.append(float(value))
            elif oid == OID_BYTEA:
                assert value.startswith(b"\\x"), value
                decoded.append(bytes.fromhex(value[2:].decode()))
            else:
                decoded.append(value.decode())
        out.append(decoded)
    return out


# -- fixtures --------------------------------------------------------------------

def _seed_container(tmp_path):
    store = FileSystemBackend(str(tmp_path / "store"))
    cache = BlockCache(str(tmp_path / "cache"))
    c = Container(store, cache=cache, name="test")
    c.create()
    local = tmp_path / "seed.sqlite"
    conn = sqlite3.connect(local)
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, "
                 "price REAL, data BLOB)")
    conn.execute("INSERT INTO items (name, price, data) VALUES ('apple', 1.5, x'0102')")
    conn.execute("INSERT INTO items (name, price, data) VALUES ('pear', 2.25, NULL)")
    conn.commit()
    conn.close()
    c.upload_database(str(local), "testdb")
    return c


@pytest.fixture()
def served(tmp_path):
    """A seeded container served over pgwire (trust auth) on an ephemeral port.

    Yields (container, port, snapshot_dir).
    """
    c = _seed_container(tmp_path)
    snap_dir = str(tmp_path / "snaps")
    backend = Backend(c, snap_dir, auth="trust")
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    yield c, port, snap_dir
    server.stop()


def _auth_server(tmp_path, auth):
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth=auth,
                      users={"alice": "secret"})
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    return server, port


# -- simple protocol ---------------------------------------------------------------

def test_select_returns_rows_and_types(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, tag = client.query(
            "SELECT id, name, price, data FROM items ORDER BY id")
        assert [name for name, _oid in columns] == ["id", "name", "price", "data"]
        assert [oid for _name, oid in columns] == [OID_INT8, OID_TEXT,
                                                   OID_FLOAT8, OID_BYTEA]
        assert decode_rows(columns, rows) == [
            [1, "apple", 1.5, b"\x01\x02"],
            [2, "pear", 2.25, None],
        ]
        assert tag == "SELECT 2"
    finally:
        client.close()


def test_write_then_read_is_durable_in_the_store(served):
    """Writes through the server land in the object store: a direct container
    read (bypassing the server entirely) sees them."""
    c, port, snap_dir = served
    client = PGClient(port)
    try:
        _cols, _rows, tag = client.query(
            "CREATE TABLE t (a INTEGER); "
            "INSERT INTO t VALUES (1); "
            "INSERT INTO t VALUES (2)")
        assert tag == "INSERT 0 1"
        columns, rows, tag = client.query("SELECT a FROM t ORDER BY a")
        assert decode_rows(columns, rows) == [[1], [2]]
        assert tag == "SELECT 2"
    finally:
        client.close()
    # bypass the server: read straight from the container
    reader = Reader(c, "testdb", snap_dir)
    conn = reader.connect()
    try:
        assert conn.execute("SELECT a FROM t ORDER BY a").fetchall() == [(1,), (2,)]
    finally:
        conn.close()


def test_multi_statement_is_one_implicit_transaction(served):
    """A failing statement rolls back the whole multi-statement query."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        with pytest.raises(PgError) as err:
            client.query("CREATE TABLE x (a INTEGER UNIQUE); "
                         "INSERT INTO x VALUES (1); "
                         "INSERT INTO x VALUES (1)")
        assert err.value.code == "23505"
        # nothing was committed: the table does not exist
        with pytest.raises(PgError) as err2:
            client.query("SELECT a FROM x")
        assert err2.value.code == "42P01"
    finally:
        client.close()


def test_syntax_error_then_connection_still_usable(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        with pytest.raises(PgError) as err:
            client.query("SELEC 1")
        assert err.value.code == "42601"
        columns, rows, tag = client.query("SELECT 1 AS one")
        assert decode_rows(columns, rows) == [[1]]
        assert tag == "SELECT 1"
    finally:
        client.close()


def test_unknown_database_rejected_at_startup(served):
    _c, port, _snap = served
    with pytest.raises(PgError) as err:
        PGClient(port, database="nope")
    assert err.value.code == "3D000"


def test_empty_query(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, tag = client.query("")
        assert columns == [] and rows == [] and tag == ""
    finally:
        client.close()


def test_copy_from_stdin_not_yet_supported(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        with pytest.raises(PgError) as err:
            client.query("COPY items FROM STDIN")
        assert err.value.code == "0A000"
    finally:
        client.close()


@pytest.mark.parametrize("auth", ["password", "md5"])
def test_password_auth(tmp_path, auth):
    server, port = _auth_server(tmp_path, auth)
    try:
        # wrong password
        with pytest.raises(PgError) as err:
            PGClient(port, user="alice", password="wrong")
        assert err.value.code == "28P01"
        # unknown user (no default password configured)
        with pytest.raises(PgError) as err:
            PGClient(port, user="mallory", password="secret")
        assert err.value.code == "28P01"
        # right password
        client = PGClient(port, user="alice", password="secret")
        try:
            columns, rows, _tag = client.query("SELECT count(*) FROM items")
            assert decode_rows(columns, rows) == [[2]]
        finally:
            client.close()
    finally:
        server.stop()


def test_ssl_refused_then_plain_startup(served):
    """Clients that attempt SSL first (psql, psycopg) must get 'N' and be
    able to continue in plain text."""
    _c, port, _snap = served
    client = PGClient(port, ssl_first=True)  # fixture client already does this
    try:
        columns, rows, _tag = client.query("SELECT 3 AS three")
        assert decode_rows(columns, rows) == [[3]]
    finally:
        client.close()


# -- extended query protocol ---------------------------------------------------------

def test_extended_select_with_params(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, tag = client.execute_extended(
            "SELECT id, name FROM items WHERE id = $1",
            params=[2], param_oids=[OID_INT8])
        assert decode_rows(columns, rows) == [[2, "pear"]]
        assert tag == "SELECT 1"
    finally:
        client.close()


def test_extended_insert_then_select(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        _c2, _r2, tag = client.execute_extended(
            "INSERT INTO items (id, name, price) VALUES ($1, $2, $3)",
            params=[3, "plum", 0.75],
            param_oids=[OID_INT8, OID_TEXT, OID_FLOAT8])
        assert tag == "INSERT 0 1"
        columns, rows, _tag = client.execute_extended(
            "SELECT id, name, price FROM items WHERE id = $1",
            params=[3], param_oids=[OID_INT8])
        assert decode_rows(columns, rows) == [[3, "plum", 0.75]]
    finally:
        client.close()


def test_extended_params_inside_string_untouched(served):
    """$1 inside a string literal must not be treated as a placeholder."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, _tag = client.execute_extended(
            "SELECT '$1' AS literal, $1 AS val", params=[7],
            param_oids=[OID_INT8])
        assert decode_rows(columns, rows) == [["$1", 7]]
    finally:
        client.close()


def test_extended_error_skips_to_sync(served):
    """An extended-protocol error is followed by ReadyForQuery at Sync, and
    the connection stays usable."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        with pytest.raises(PgError) as err:
            client.execute_extended("SELEC 1")
        assert err.value.code == "42601"
        columns, rows, _tag = client.execute_extended("SELECT 5 AS five")
        assert decode_rows(columns, rows) == [[5]]
    finally:
        client.close()


def test_returning_rejected_at_parse(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        with pytest.raises(PgError) as err:
            client.execute_extended(
                "INSERT INTO items (id, name) VALUES ($1, $2) RETURNING id",
                params=[9, "x"], param_oids=[OID_INT8, OID_TEXT])
        assert err.value.code == "0A000"
    finally:
        client.close()


# -- transactions ---------------------------------------------------------------------

def test_transaction_begin_commit(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        _c1, _r1, tag = client.query("BEGIN")
        assert tag == "BEGIN"
        assert client.last_status == b"T"
        client.query("CREATE TABLE tx (a INTEGER)")
        client.query("INSERT INTO tx VALUES (1)")
        # uncommitted: a second connection must not see the table
        other = PGClient(port)
        try:
            with pytest.raises(PgError) as err:
                other.query("SELECT a FROM tx")
            assert err.value.code == "42P01"
        finally:
            other.close()
        _c2, _r2, tag = client.query("COMMIT")
        assert tag == "COMMIT"
        assert client.last_status == b"I"
        columns, rows, _tag = client.query("SELECT a FROM tx")
        assert decode_rows(columns, rows) == [[1]]
    finally:
        client.close()


def test_transaction_rollback(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("BEGIN")
        client.query("CREATE TABLE rb (a INTEGER)")
        client.query("INSERT INTO rb VALUES (1)")
        _c1, _r1, tag = client.query("ROLLBACK")
        assert tag == "ROLLBACK"
        assert client.last_status == b"I"
        with pytest.raises(PgError) as err:
            client.query("SELECT a FROM rb")
        assert err.value.code == "42P01"
    finally:
        client.close()


def test_failed_transaction_rejects_until_rollback(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("BEGIN")
        client.query("CREATE TABLE ft (a INTEGER UNIQUE)")
        client.query("INSERT INTO ft VALUES (1)")
        with pytest.raises(PgError) as err:
            client.query("INSERT INTO ft VALUES (1)")
        assert err.value.code == "23505"
        assert client.last_status == b"E"
        # further statements are rejected with 25P02
        with pytest.raises(PgError) as err2:
            client.query("SELECT a FROM ft")
        assert err2.value.code == "25P02"
        # COMMIT in a failed transaction rolls back
        _c1, _r1, tag = client.query("COMMIT")
        assert tag == "ROLLBACK"
        with pytest.raises(PgError) as err3:
            client.query("SELECT a FROM ft")
        assert err3.value.code == "42P01"
    finally:
        client.close()


def test_savepoint_and_rollback_to(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("BEGIN")
        client.query("CREATE TABLE sp (a INTEGER)")
        client.query("INSERT INTO sp VALUES (1)")
        client.query("SAVEPOINT s1")
        client.query("INSERT INTO sp VALUES (2)")
        client.query("ROLLBACK TO s1")
        client.query("COMMIT")
        columns, rows, _tag = client.query("SELECT a FROM sp ORDER BY a")
        assert decode_rows(columns, rows) == [[1]]
    finally:
        client.close()


def test_connection_drop_rolls_back_open_transaction(served):
    _c, port, _snap = served
    client = PGClient(port)
    client.query("BEGIN")
    client.query("CREATE TABLE drop_tx (a INTEGER)")
    client.query("INSERT INTO drop_tx VALUES (1)")
    client.close(terminate=False)  # abrupt drop, no Terminate message
    other = PGClient(port)
    try:
        with pytest.raises(PgError) as err:
            other.query("SELECT a FROM drop_tx")
        assert err.value.code == "42P01"
    finally:
        other.close()


def test_transaction_via_extended_protocol(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.execute_extended("BEGIN")
        assert client.last_status == b"T"
        client.execute_extended("INSERT INTO items (id, name) VALUES ($1, $2)",
                                params=[4, "fig"],
                                param_oids=[OID_INT8, OID_TEXT])
        client.execute_extended("COMMIT")
        assert client.last_status == b"I"
        columns, rows, _tag = client.query("SELECT name FROM items WHERE id = 4")
        assert decode_rows(columns, rows) == [["fig"]]
    finally:
        client.close()
