"""Tests for the PostgreSQL wire frontend (blobsql.serve.pgwire).

Stdlib-only: a minimal PostgreSQL client speaks the simple and extended
query protocols directly over a socket, so no psycopg dependency is needed.
The tests also verify the durability property: writes committed through the
server are readable straight from the container (bypassing the server),
proving the server holds no authoritative state.
"""

import base64
import hashlib
import hmac
import os
import socket
import sqlite3
import struct

import pytest

from blobsql.backends import FileSystemBackend
from blobsql.cache import BlockCache
from blobsql.engine import Container
from blobsql.reader import Reader
from blobsql.serve import (Backend, InstanceMapRouter, RootPrefixRouter,
                           Server)
from blobsql.serve.pgwire import (OID_BYTEA, OID_FLOAT8, OID_INT8, OID_TEXT,
                                  PGHandler)
from blobsql.serve.scram import (ScramServerSession, format_verifier,
                                 parse_verifier, verifier_from_password)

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
                elif code == 10:  # SASL mechanisms request
                    assert password is not None, "server asked for a password"
                    mechs = [m for m in payload[4:].split(b"\x00") if m]
                    assert b"SCRAM-SHA-256" in mechs, mechs
                    self._scram_nonce = base64.b64encode(
                        os.urandom(18)).decode()
                    self._scram_bare = f"n=,r={self._scram_nonce}"
                    first = ("n,," + self._scram_bare).encode()
                    self._send_msg(b"p", b"SCRAM-SHA-256\x00"
                                   + struct.pack("!i", len(first)) + first)
                elif code == 11:  # SASL continue: server-first-message
                    server_first = payload[4:].decode()
                    attrs = dict(p.split("=", 1)
                                 for p in server_first.split(","))
                    full_nonce = attrs["r"]
                    assert full_nonce.startswith(self._scram_nonce)
                    salt = base64.b64decode(attrs["s"])
                    iterations = int(attrs["i"])
                    salted = hashlib.pbkdf2_hmac(
                        "sha256", password.encode(), salt, iterations)
                    client_key = hmac.new(salted, b"Client Key",
                                          hashlib.sha256).digest()
                    stored_key = hashlib.sha256(client_key).digest()
                    without_proof = f"c=biws,r={full_nonce}"
                    auth_msg = (f"{self._scram_bare},{server_first},"
                                f"{without_proof}")
                    client_sig = hmac.new(stored_key, auth_msg.encode(),
                                          hashlib.sha256).digest()
                    proof = bytes(a ^ b
                                  for a, b in zip(client_key, client_sig))
                    server_key = hmac.new(salted, b"Server Key",
                                          hashlib.sha256).digest()
                    self._scram_server_sig = base64.b64encode(
                        hmac.new(server_key, auth_msg.encode(),
                                 hashlib.sha256).digest()).decode()
                    final = (f"{without_proof},p="
                             f"{base64.b64encode(proof).decode()}").encode()
                    self._send_msg(b"p", final)
                elif code == 12:  # SASL final: server-final-message
                    server_final = payload[4:].decode()
                    assert server_final == "v=" + self._scram_server_sig, \
                        server_final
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

    def execute_extended(self, sql, params=(), param_oids=None,
                         param_fmts=None, result_fmts=None):
        """Extended protocol: Parse/Bind/Describe(portal)/Execute/Sync.

        params are sent in text format unless param_fmts gives per-param
        format codes (0=text, 1=binary); param_oids declares their types
        (0 = unspecified). result_fmts requests result formats the same
        way (None = all text). Returns (columns, rows, tag); rows hold
        raw bytes per value, so binary results stay inspectable.
        """
        param_oids = list(param_oids or [0] * len(params))
        parse = (b"\x00" + sql.encode() + b"\x00"
                 + struct.pack("!h", len(param_oids))
                 + b"".join(struct.pack("!I", o) for o in param_oids))
        self._send_msg(b"P", parse)
        bind = b"\x00\x00"  # unnamed portal -> unnamed statement
        fmts = list(param_fmts) if param_fmts is not None else []
        if fmts:
            bind += struct.pack("!h", len(fmts))
            bind += b"".join(struct.pack("!h", f) for f in fmts)
        else:
            bind += struct.pack("!h", 0)  # param formats: none = all text
        bind += struct.pack("!h", len(params))
        for i, v in enumerate(params):
            if v is None:
                bind += struct.pack("!i", -1)
            else:
                fmt = fmts[i] if i < len(fmts) else (fmts[0] if fmts else 0)
                if fmt == 1 and isinstance(v, bytes):
                    b = v
                else:
                    b = v if isinstance(v, bytes) else str(v).encode()
                bind += struct.pack("!i", len(b)) + b
        if result_fmts:
            bind += struct.pack("!h", len(result_fmts))
            bind += b"".join(struct.pack("!h", f) for f in result_fmts)
        else:
            bind += struct.pack("!h", 0)  # result formats: none = all text
        self._send_msg(b"B", bind)
        self._send_msg(b"D", b"P\x00")  # Describe portal
        self._send_msg(b"E", b"\x00" + struct.pack("!i", 0))  # Execute
        self._send_msg(b"S", b"")  # Sync
        return self._collect_until_ready()

    def _expect_copy_in_response(self):
        """Read until CopyInResponse ('G'); raise a stored error at 'Z'."""
        error = None
        while True:
            mtype, payload = self._read_message()
            if mtype == b"G":
                return
            if mtype == b"E":
                error = PgError(*self._parse_error(payload))
            elif mtype == b"Z":
                self.last_status = payload[:1]
                if error is not None:
                    raise error
                raise AssertionError("ReadyForQuery without CopyInResponse")

    def copy_simple(self, sql, data: bytes):
        """Simple-protocol COPY FROM STDIN; returns (columns, rows, tag)."""
        self._send_msg(b"Q", sql.encode() + b"\x00")
        self._expect_copy_in_response()
        self._send_msg(b"d", data)
        self._send_msg(b"c", b"")  # CopyDone
        return self._collect_until_ready()

    def copy_extended(self, sql, data: bytes):
        """Extended-protocol COPY FROM STDIN; returns (columns, rows, tag)."""
        self._send_msg(b"P", b"\x00" + sql.encode() + b"\x00"
                       + struct.pack("!h", 0))
        self._send_msg(b"B", b"\x00\x00" + struct.pack("!h", 0)
                       + struct.pack("!h", 0) + struct.pack("!h", 0))
        self._send_msg(b"D", b"P\x00")
        self._send_msg(b"E", b"\x00" + struct.pack("!i", 0))
        self._expect_copy_in_response()
        self._send_msg(b"d", data)
        self._send_msg(b"c", b"")  # CopyDone
        self._send_msg(b"S", b"")  # Sync
        return self._collect_until_ready()

    def copy_to(self, sql):
        """COPY TO STDOUT; returns (format_code, ncols, data_bytes, tag)."""
        self._send_msg(b"Q", sql.encode() + b"\x00")
        mtype, payload = self._read_message()
        if mtype == b"E":
            error = PgError(*self._parse_error(payload))
            while True:
                m2, p2 = self._read_message()
                if m2 == b"Z":
                    self.last_status = p2[:1]
                    raise error
        assert mtype == b"H", f"expected CopyOutResponse, got {mtype!r}"
        fmt, ncols = struct.unpack("!Bh", payload[:3])
        data = b""
        tag = None
        while True:
            mtype, payload = self._read_message()
            if mtype == b"d":
                data += payload
            elif mtype == b"C":
                tag = payload.rstrip(b"\x00").decode()
            elif mtype == b"E":
                raise PgError(*self._parse_error(payload))
            elif mtype == b"Z":
                self.last_status = payload[:1]
                return fmt, ncols, data, tag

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


def test_copy_simple(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE c (a INTEGER, b TEXT)")
        _cols, _rows, tag = client.copy_simple(
            "COPY c (a, b) FROM STDIN", b"1\tone\n2\ttwo\n")
        assert tag == "COPY 2"
        columns, rows, _tag = client.query("SELECT a, b FROM c ORDER BY a")
        assert decode_rows(columns, rows) == [[1, "one"], [2, "two"]]
    finally:
        client.close()


def test_copy_simple_no_column_list_and_nulls(served):
    """Without a column list the columns come from the table; \\N is NULL."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE c2 (a INTEGER, b TEXT)")
        _cols, _rows, tag = client.copy_simple(
            "COPY c2 FROM STDIN", b"1\t\\N\n2\tescaped\\ttab\n")
        assert tag == "COPY 2"
        columns, rows, _tag = client.query("SELECT a, b FROM c2 ORDER BY a")
        assert decode_rows(columns, rows) == [[1, None], [2, "escaped\ttab"]]
    finally:
        client.close()


def test_copy_extended(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE c3 (a INTEGER, b TEXT)")
        _cols, _rows, tag = client.copy_extended(
            "COPY c3 (a, b) FROM STDIN", b"7\tseven\n")
        assert tag == "COPY 1"
        columns, rows, _tag = client.query("SELECT a, b FROM c3")
        assert decode_rows(columns, rows) == [[7, "seven"]]
    finally:
        client.close()


def test_copy_quoted_qualified_names(served):
    """DuckDB's postgres writer sends COPY "public"."t" ("a", ...) FROM
    STDIN; quoted and schema-qualified names must parse correctly."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query('CREATE TABLE "c4" (a INTEGER, b TEXT)')
        _cols, _rows, tag = client.copy_simple(
            'COPY "public"."c4" ("a", "b") FROM STDIN', b"1\tone\n")
        assert tag == "COPY 1"
        columns, rows, _tag = client.query('SELECT a, b FROM "c4"')
        assert decode_rows(columns, rows) == [[1, "one"]]
        # COPY TO with a quoted qualified table name
        fmt, ncols, data, tag = client.copy_to('COPY "public"."c4" TO STDOUT')
        assert fmt == 0 and ncols == 2 and tag == "COPY 1"
        assert data == b"1\tone\n"
        # a non-public schema is still refused
        with pytest.raises(PgError) as err:
            client.copy_simple('COPY "other"."c4" FROM STDIN', b"1\n")
        assert "schema-qualified COPY" in err.value.message
    finally:
        client.close()


def _binary_copy_payload(rows):
    """Hand-built PostgreSQL binary COPY data (spec-level encoder):
    signature, flags, per-row int16 field count, per-field int32 length
    + big-endian value, int16 -1 trailer. Ints encode as int8, floats as
    float8, bools as 1 byte, bytes raw, strings utf-8."""
    out = [b"PGCOPY\n\xff\r\n\x00", struct.pack("!II", 0, 0)]
    for row in rows:
        out.append(struct.pack("!h", len(row)))
        for value in row:
            if value is None:
                out.append(struct.pack("!i", -1))
            elif isinstance(value, bool):
                out.append(struct.pack("!i", 1)
                           + (b"\x01" if value else b"\x00"))
            elif isinstance(value, int):
                out.append(struct.pack("!i", 8) + struct.pack("!q", value))
            elif isinstance(value, float):
                out.append(struct.pack("!i", 8) + struct.pack("!d", value))
            elif isinstance(value, bytes):
                out.append(struct.pack("!i", len(value)) + value)
            else:
                b = str(value).encode()
                out.append(struct.pack("!i", len(b)) + b)
    out.append(struct.pack("!h", -1))
    return b"".join(out)


def test_copy_binary_from_stdin(served):
    """Binary-format COPY FROM STDIN (what DuckDB's postgres writer
    sends): CopyInResponse advertises binary, values decode per the
    catalog's column types."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query('CREATE TABLE cb (id BIGINT, name TEXT, score DOUBLE, '
                     'flag BOOLEAN, blob BLOB)')
        payload = _binary_copy_payload([
            (1, "one", 1.5, True, b"\x01\x02"),
            (2, None, -2.25, False, None),
        ])
        client._send_msg(
            b"Q",
            b'COPY "public"."cb" ("id", "name", "score", "flag", "blob") '
            b"FROM STDIN (FORMAT BINARY)\x00")
        mtype, g = client._read_message()
        assert mtype == b"G", mtype
        overall, ncols = struct.unpack("!Bh", g[:3])
        assert overall == 1 and ncols == 5  # binary advertised
        fmts = struct.unpack(f"!{ncols}h", g[3:3 + 2 * ncols])
        assert fmts == (1,) * ncols
        client._send_msg(b"d", payload)
        client._send_msg(b"c", b"")
        _cols, _rows, tag = client._collect_until_ready()
        assert tag == "COPY 2"
        columns, rows, _tag = client.query(
            "SELECT id, name, score, flag, blob FROM cb ORDER BY id")
        assert decode_rows(columns, rows) == [
            [1, "one", 1.5, "t", b"\x01\x02"],
            [2, None, -2.25, "f", None],
        ]
    finally:
        client.close()


def test_copy_binary_roundtrip(served):
    """COPY TO STDOUT (FORMAT BINARY) output feeds back into COPY FROM
    STDIN (FORMAT BINARY) on another table."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE cb2 (id BIGINT, name TEXT, score DOUBLE)")
        client.query("INSERT INTO cb2 VALUES (1, 'one', 1.5), (2, 'two', 2.5)")
        fmt, ncols, data, tag = client.copy_to(
            "COPY (SELECT id, name, score FROM cb2 ORDER BY id) "
            "TO STDOUT (FORMAT BINARY)")
        assert fmt == 1 and tag == "COPY 2"
        client.query("CREATE TABLE cb3 (id BIGINT, name TEXT, score DOUBLE)")
        _c2, _r2, tag2 = client.copy_simple(
            "COPY cb3 (id, name, score) FROM STDIN (FORMAT BINARY)", data)
        assert tag2 == "COPY 2"
        columns, rows, _tag = client.query(
            "SELECT id, name, score FROM cb3 ORDER BY id")
        assert decode_rows(columns, rows) == [[1, "one", 1.5], [2, "two", 2.5]]
    finally:
        client.close()


def test_copy_binary_bad_signature(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE cb4 (id BIGINT)")
        with pytest.raises(PgError) as err:
            client.copy_simple(
                "COPY cb4 (id) FROM STDIN (FORMAT BINARY)", b"not binary")
        assert err.value.code == "22P04"
    finally:
        client.close()


def test_copy_binary_unsupported_type(served):
    """date columns have no well-defined binary decode here (no codec
    yet); refuse loudly instead of silently misdecoding. timestamp/
    timestamptz are supported via their codecs (test_pgwire_jdbc.py)."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE cb5 (d DATE)")
        payload = _binary_copy_payload([(0,)])  # int32 days
        with pytest.raises(PgError) as err:
            client.copy_simple(
                "COPY cb5 (d) FROM STDIN (FORMAT BINARY)", payload)
        assert err.value.code == "0A000"
        assert "binary COPY" in err.value.message
    finally:
        client.close()


def test_copy_inside_transaction(served):
    """COPY on the transaction's working copy; COMMIT makes it visible."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("BEGIN")
        client.query("CREATE TABLE c4 (a INTEGER)")
        _cols, _rows, tag = client.copy_simple(
            "COPY c4 FROM STDIN", b"1\n2\n3\n")
        assert tag == "COPY 3"
        client.query("COMMIT")
        columns, rows, _tag = client.query("SELECT count(*) FROM c4")
        assert decode_rows(columns, rows) == [[3]]
    finally:
        client.close()


def test_copy_bad_row_width(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE c5 (a INTEGER, b TEXT)")
        with pytest.raises(PgError) as err:
            client.copy_simple("COPY c5 FROM STDIN", b"1\n")  # 1 field, want 2
        assert err.value.code == "22P04"
    finally:
        client.close()


def test_copy_unknown_table(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        with pytest.raises(PgError) as err:
            client.copy_simple("COPY nosuchtable FROM STDIN", b"1\n")
        assert err.value.code == "42P01"
    finally:
        client.close()


# -- catalog emulation ------------------------------------------------------------

def test_information_schema_tables(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, _tag = client.query(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_schema = 'public' ORDER BY table_name")
        assert decode_rows(columns, rows) == [["items", "BASE TABLE"]]
    finally:
        client.close()


def test_information_schema_columns(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, _tag = client.query(
            "SELECT column_name, data_type, is_nullable "
            "FROM information_schema.columns WHERE table_name = 'items' "
            "ORDER BY ordinal_position")
        assert decode_rows(columns, rows) == [
            ["id", "bigint", "NO"],
            ["name", "text", "YES"],
            ["price", "double precision", "YES"],
            ["data", "bytea", "YES"],
        ]
    finally:
        client.close()


def test_pg_catalog_pg_tables(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, _tag = client.query(
            "SELECT schemaname, tablename FROM pg_catalog.pg_tables")
        assert decode_rows(columns, rows) == [["public", "items"]]
    finally:
        client.close()


def test_catalog_join_with_user_table(served):
    """Catalog tables join with user tables across the attached databases."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, _tag = client.query(
            "SELECT t.table_name, count(*) FROM information_schema.tables t "
            "JOIN items i ON t.table_name = 'items' GROUP BY t.table_name")
        assert decode_rows(columns, rows) == [["items", 2]]
    finally:
        client.close()


def test_pg_class_attribute_join_unqualified(served):
    """DuckDB-style catalog join over unqualified names (TEMP view aliases)."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, _tag = client.query(
            "SELECT c.relname, a.attname, t.typname FROM pg_class c "
            "JOIN pg_attribute a ON c.oid = a.attrelid "
            "JOIN pg_type t ON a.atttypid = t.oid "
            "WHERE c.relname = 'items' ORDER BY a.attnum")
        assert decode_rows(columns, rows) == [
            ["items", "id", "int8"],
            ["items", "name", "text"],
            ["items", "price", "float8"],
            ["items", "data", "bytea"],
        ]
    finally:
        client.close()


# Flyway's schema-emptiness probe (Unity Catalog --upgrade-schema): UNION of
# pg_class / pg_type / pg_proc branches, extension membership via pg_depend.
# ($n placeholders: pgjdbc binds the schema name three times.)
_FLYWAY_EMPTY_PROBE = (
    "SELECT EXISTS ("
    "SELECT c.oid FROM pg_catalog.pg_class c "
    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
    "LEFT JOIN pg_catalog.pg_depend d ON d.objid = c.oid AND d.deptype = 'e' "
    "WHERE n.nspname = $1 AND d.objid IS NULL "
    "AND c.relkind IN ('r','v','S','t') "
    "UNION ALL "
    "SELECT t.oid FROM pg_catalog.pg_type t "
    "JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace "
    "LEFT JOIN pg_catalog.pg_depend d ON d.objid = t.oid AND d.deptype = 'e' "
    "WHERE n.nspname = $2 AND d.objid IS NULL "
    "AND t.typcategory NOT IN ('A','C') "
    "UNION ALL "
    "SELECT p.oid FROM pg_catalog.pg_proc p "
    "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
    "LEFT JOIN pg_catalog.pg_depend d ON d.objid = p.oid AND d.deptype = 'e' "
    "WHERE n.nspname = $3 AND d.objid IS NULL)")


def test_flyway_schema_empty_probe(served):
    """The probe is true while tables exist, false on an empty schema;
    composite/array types of user tables never count as content."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        params = ["public", "public", "public"]
        # seeded fixture has the items table
        _cols, rows, _tag = client.execute_extended(_FLYWAY_EMPTY_PROBE,
                                                    params)
        assert decode_rows(_cols, rows) == [[True]]
        client.query("DROP TABLE items")
        _cols, rows, _tag = client.execute_extended(_FLYWAY_EMPTY_PROBE,
                                                    params)
        assert decode_rows(_cols, rows) == [[False]]
        client.query("CREATE TABLE probe_target (id int8, tag text)")
        _cols, rows, _tag = client.execute_extended(_FLYWAY_EMPTY_PROBE,
                                                    params)
        assert decode_rows(_cols, rows) == [[True]]
        # Flyway's rds_superuser probe over unqualified pg_roles
        _cols, rows, _tag = client.query(
            "SELECT rolname FROM pg_roles WHERE rolname ILIKE 'rds_superuser'")
        assert decode_rows(_cols, rows) == []
        _cols, rows, _tag = client.query("SELECT rolname FROM pg_roles")
        assert decode_rows(_cols, rows) == [["test"]]
    finally:
        client.close()


def test_pg_settings_default_transaction_isolation(served):
    """pgjdbc's getTransactionIsolation reads default_transaction_isolation
    from pg_settings and raises client-side when the row is missing."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        cols, rows, _tag = client.query(
            "SELECT setting FROM pg_catalog.pg_settings "
            "WHERE name = 'default_transaction_isolation'")
        assert decode_rows(cols, rows) == [["read committed"]]
        cols, rows, _tag = client.query(
            "SELECT setting FROM pg_settings WHERE name = 'server_version'")
        assert decode_rows(cols, rows) == [["16.0"]]
    finally:
        client.close()


# -- COPY TO STDOUT -----------------------------------------------------------------

def test_copy_to_stdout_text(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        fmt, ncols, data, tag = client.copy_to(
            "COPY (SELECT id, name FROM items ORDER BY id) TO STDOUT")
        assert fmt == 0 and ncols == 2
        assert data == b"1\tapple\n2\tpear\n"
        assert tag == "COPY 2"
    finally:
        client.close()


def test_copy_to_stdout_binary(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        fmt, ncols, data, tag = client.copy_to(
            'COPY (SELECT id, name FROM items ORDER BY id) TO STDOUT '
            '(FORMAT "binary")')
        assert fmt == 1 and ncols == 2
        assert data.startswith(b"PGCOPY\n\xff\r\n\x00")
        # header: 11-byte signature + int32 flags + int32 ext length = 19
        off = 19
        rows = []
        while True:
            (nfields,) = struct.unpack("!h", data[off:off + 2])
            off += 2
            if nfields == -1:
                break
            row = []
            for _ in range(nfields):
                (length,) = struct.unpack("!i", data[off:off + 4])
                off += 4
                if length == -1:
                    row.append(None)
                else:
                    row.append(data[off:off + length])
                    off += length
            rows.append(row)
        assert len(rows) == 2
        # id is int8 (8-byte big-endian), name is text
        assert struct.unpack("!q", rows[0][0])[0] == 1
        assert rows[0][1] == b"apple"
        assert struct.unpack("!q", rows[1][0])[0] == 2
        assert rows[1][1] == b"pear"
        assert tag == "COPY 2"
    finally:
        client.close()


def test_copy_to_table_form(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        fmt, ncols, data, tag = client.copy_to("COPY items TO STDOUT")
        assert fmt == 0 and ncols == 4
        assert tag == "COPY 2"
        # bytea in COPY text format: \x hex with the backslash escaped
        assert data.startswith(b"1\tapple\t1.5\t\\\\x0102\n")
        assert b"2\tpear\t2.25\t\\N\n" in data
    finally:
        client.close()


# -- SQL rewrites and PostgreSQL functions --------------------------------------------

def test_public_schema_qualifier_stripped(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, _tag = client.query(
            'SELECT "id" FROM "public"."items" ORDER BY "id"')
        assert decode_rows(columns, rows) == [[1], [2]]
        columns, rows, _tag = client.query(
            "SELECT id FROM public.items ORDER BY id")
        assert decode_rows(columns, rows) == [[1], [2]]
    finally:
        client.close()


def test_pg_cast_syntax_rewritten(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, _tag = client.query("SELECT '42'::int AS n")
        assert decode_rows(columns, rows) == [[42]]
    finally:
        client.close()


def test_alias_keyword_quoted(served):
    """AS notnull collides with a SQLite reserved word; it must be quoted."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, _tag = client.query("SELECT 1 AS notnull")
        assert [name for name, _oid in columns] == ["notnull"]
        assert decode_rows(columns, rows) == [[1]]
    finally:
        client.close()


def test_discard_all_noop(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        _columns, _rows, tag = client.query("DISCARD ALL")
        assert tag == "DISCARD ALL"
    finally:
        client.close()


def test_postgres_scalar_functions(served):
    _c, port, _snap = served
    client = PGClient(port)
    try:
        columns, rows, _tag = client.query("SELECT version()")
        assert b"PostgreSQL" in rows[0][0]
        columns, rows, _tag = client.query("SELECT current_database()")
        assert decode_rows(columns, rows) == [["testdb"]]
        columns, rows, _tag = client.query(
            "SELECT split_part('a-b-c', '-', 2)")
        assert decode_rows(columns, rows) == [["b"]]
        columns, rows, _tag = client.query("SELECT to_regclass('items')")
        assert decode_rows(columns, rows) == [["items"]]
        columns, rows, _tag = client.query("SELECT to_regclass('nope')")
        assert decode_rows(columns, rows) == [[None]]
        columns, rows, _tag = client.query("SELECT current_setting('TimeZone')")
        assert decode_rows(columns, rows) == [["UTC"]]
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


def test_lazy_begin_overlapping_transactions(served):
    """BEGIN takes no write lease: two connections can hold open
    transactions at once (PostgreSQL semantics). The write lease is
    taken at each connection's first write; reads before that see the
    latest committed state (read committed)."""
    _c, port, _snap = served
    first, second = PGClient(port), PGClient(port)
    try:
        first.query("BEGIN")
        second.query("BEGIN")  # previously blocked/failed on the lease
        assert first.last_status == b"T" and second.last_status == b"T"
        # A read inside a not-yet-written transaction sees the latest
        # committed state, not a snapshot frozen at BEGIN.
        second.query("INSERT INTO items (id, name) VALUES (10, 'ten')")
        second.query("COMMIT")
        cols, rows, _tag = first.query("SELECT name FROM items WHERE id = 10")
        assert decode_rows(cols, rows) == [["ten"]]
        # Read-your-writes once the first transaction writes.
        first.query("INSERT INTO items (id, name) VALUES (11, 'eleven')")
        cols, rows, _tag = first.query("SELECT name FROM items WHERE id = 11")
        assert decode_rows(cols, rows) == [["eleven"]]
        # ...while the other connection still cannot see them.
        cols, rows, _tag = second.query("SELECT name FROM items WHERE id = 11")
        assert decode_rows(cols, rows) == []
        first.query("COMMIT")
        second.query("ROLLBACK")  # no writes: plain no-op
        cols, rows, _tag = second.query("SELECT name FROM items WHERE id = 11")
        assert decode_rows(cols, rows) == [["eleven"]]
    finally:
        first.close()
        second.close()


def test_lazy_begin_commit_without_writes(served):
    """COMMIT/ROLLBACK of a transaction that never wrote are no-ops."""
    _c, port, _snap = served
    client = PGClient(port)
    try:
        client.query("BEGIN")
        cols, rows, _tag = client.query("SELECT count(*) FROM items")
        assert decode_rows(cols, rows) == [[2]]
        _c1, _r1, tag = client.query("COMMIT")
        assert tag == "COMMIT" and client.last_status == b"I"
        client.query("BEGIN")
        _c2, _r2, tag = client.query("ROLLBACK")
        assert tag == "ROLLBACK" and client.last_status == b"I"
        # BEGIN inside an open transaction is still refused
        client.query("BEGIN")
        with pytest.raises(PgError) as err:
            client.query("BEGIN")
        assert err.value.code == "25001"
        client.query("ROLLBACK")
    finally:
        client.close()


def test_commit_replays_after_concurrent_commit(served):
    """An explicit transaction holds no lease between statements, so a
    second connection can write and commit mid-transaction; the first
    transaction's COMMIT then replays its statements on a fresh snapshot
    instead of deadlocking or clobbering the concurrent write."""
    _c, port, _snap = served
    first, second = PGClient(port), PGClient(port)
    try:
        first.query("BEGIN")
        first.query("INSERT INTO items (id, name) VALUES (20, 'twenty')")
        # The open transaction holds no lease: the second connection
        # writes and commits without waiting (previously this blocked
        # behind the first transaction's lease until lease_wait).
        second.query("INSERT INTO items (id, name) VALUES (21, 'one')")
        # COMMIT lost the race -> replay on a fresh snapshot -> success.
        _c1, _r1, tag = first.query("COMMIT")
        assert tag == "COMMIT"
        cols, rows, _tag = second.query(
            "SELECT name FROM items WHERE id IN (20, 21) ORDER BY id")
        assert decode_rows(cols, rows) == [["twenty"], ["one"]]
    finally:
        first.close()
        second.close()


def test_commit_replay_failure_rolls_back_40001(served):
    """When a replayed statement now fails (the concurrent transaction
    created the same table), the COMMIT rolls back with 40001 instead of
    clobbering or half-applying."""
    _c, port, _snap = served
    first, second = PGClient(port), PGClient(port)
    try:
        first.query("BEGIN")
        first.query("CREATE TABLE clash (a INTEGER)")
        second.query("CREATE TABLE clash (a INTEGER)")
        with pytest.raises(PgError) as err:
            first.query("COMMIT")
        assert err.value.code == "40001"
        # The first transaction rolled back; the second one's table stands.
        assert first.last_status == b"I"
        cols, rows, _tag = second.query(
            "SELECT count(*) FROM clash")
        assert decode_rows(cols, rows) == [[0]]
    finally:
        first.close()
        second.close()


# -- P3: SCRAM-SHA-256 auth ---------------------------------------------------------

def test_scram_rfc7677_vector():
    """The RFC 7677 section 3 example exchange (user 'user', password
    'pencil'), replayed against our server-side session with the fixed
    salt and server nonce from the RFC."""
    salt = base64.b64decode("W22ZaJ0SNY7soEsUEjb6gQ==")
    verifier = verifier_from_password("pencil", salt=salt, iterations=4096)
    session = ScramServerSession(
        verifier, nonce_fn=lambda: "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0")
    server_first = session.start("n,,n=user,r=rOprNGfwEbeRWgbNEkqO")
    assert server_first == (
        "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
        "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
    server_final = session.finish(
        "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
        "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=")
    assert server_final == "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="


def test_scram_verifier_format_roundtrip():
    v = verifier_from_password("secret", salt=b"0123456789abcdef")
    assert parse_verifier(format_verifier(v)) == v


def _scram_server(tmp_path, users, default_password=None):
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="scram", users=users,
                      default_password=default_password)
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    return server, server.start()


def test_scram_auth_success(tmp_path):
    server, port = _scram_server(tmp_path, {"alice": "secret"})
    try:
        client = PGClient(port, user="alice", database="testdb",
                          password="secret")
        try:
            _c, rows, _t = client.query("SELECT name FROM items ORDER BY id")
            assert [r[0] for r in rows] == [b"apple", b"pear"]
        finally:
            client.close()
    finally:
        server.stop()


def test_scram_wrong_password(tmp_path):
    server, port = _scram_server(tmp_path, {"alice": "secret"})
    try:
        with pytest.raises(PgError) as exc:
            PGClient(port, user="alice", database="testdb", password="wrong")
        assert exc.value.code == "28P01"
    finally:
        server.stop()


def test_scram_unknown_user_gets_mock_exchange(tmp_path):
    """Unknown users get a full exchange that fails at the proof check
    (no user enumeration), like PostgreSQL's mock authentication."""
    server, port = _scram_server(tmp_path, {"alice": "secret"})
    try:
        with pytest.raises(PgError) as exc:
            PGClient(port, user="mallory", database="testdb", password="x")
        assert exc.value.code == "28P01"
    finally:
        server.stop()


def test_scram_precomputed_verifier(tmp_path):
    """A user entry may hold a PostgreSQL-format verifier instead of a
    plaintext password."""
    verifier = format_verifier(verifier_from_password("secret"))
    server, port = _scram_server(tmp_path, {"alice": {"verifier": verifier}})
    try:
        client = PGClient(port, user="alice", database="testdb",
                          password="secret")
        try:
            client.query("SELECT 1")
        finally:
            client.close()
        with pytest.raises(PgError) as exc:
            PGClient(port, user="alice", database="testdb", password="wrong")
        assert exc.value.code == "28P01"
    finally:
        server.stop()


def test_scram_default_password(tmp_path):
    server, port = _scram_server(tmp_path, {}, default_password="secret")
    try:
        client = PGClient(port, user="anyone", database="testdb",
                          password="secret")
        try:
            client.query("SELECT 1")
        finally:
            client.close()
    finally:
        server.stop()


# -- P3: authorize hook (CONNECT grants) ----------------------------------------------

def test_authorize_restricts_databases(tmp_path):
    c = _seed_container(tmp_path)
    c.copy_database("testdb", "otherdb")
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust",
                      users={"alice": {"databases": ["testdb"]}})
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    try:
        client = PGClient(port, user="alice", database="testdb")
        try:
            client.query("SELECT 1")
        finally:
            client.close()
        with pytest.raises(PgError) as exc:
            PGClient(port, user="alice", database="otherdb")
        assert exc.value.code == "42501"
        # users without an entry keep the default allow
        client = PGClient(port, user="bob", database="otherdb")
        client.close()
    finally:
        server.stop()


# -- P3: instance routing (instance = container, branch = database) -------------------

def _instance_containers(base):
    """Two instance containers under base/<name>/store, each with a 'main'
    database holding one table named after the instance."""
    containers = {}
    for name in ("aa", "bb"):
        store = FileSystemBackend(str(base / name / "store"))
        cache = BlockCache(str(base / name / "cache"))
        c = Container(store, cache=cache, name=name)
        c.create()
        local = base / f"{name}.sqlite"
        conn = sqlite3.connect(local)
        conn.execute(f"CREATE TABLE items_{name} (id INTEGER PRIMARY KEY, "
                     "v TEXT)")
        conn.execute(f"INSERT INTO items_{name} (v) VALUES ('{name}-row')")
        conn.commit()
        conn.close()
        c.upload_database(str(local), "main")
        containers[name] = c
    return containers


def _routed_server(tmp_path, containers):
    router = InstanceMapRouter(containers)
    backend = Backend(None, str(tmp_path / "snaps"), auth="trust",
                      router=router)
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    return server, server.start()


def test_instance_routing(tmp_path):
    containers = _instance_containers(tmp_path)
    containers["aa"].copy_database("main", "branch1")
    server, port = _routed_server(tmp_path, containers)
    try:
        # bare instance name routes to the container's main database
        client = PGClient(port, database="aa")
        try:
            _c, rows, _t = client.query("SELECT v FROM items_aa")
            assert rows == [[b"aa-row"]]
            _c, rows, _t = client.query("SELECT current_database()")
            assert rows == [[b"aa"]]
        finally:
            client.close()
        # instance/branch routes to the branch database (CoW fork)
        client = PGClient(port, database="aa/branch1")
        try:
            _c, rows, _t = client.query("SELECT v FROM items_aa")
            assert rows == [[b"aa-row"]]
            _c, rows, _t = client.query("SELECT current_database()")
            assert rows == [[b"aa/branch1"]]
        finally:
            client.close()
        # a different instance is a different container
        client = PGClient(port, database="bb")
        try:
            _c, rows, _t = client.query("SELECT v FROM items_bb")
            assert rows == [[b"bb-row"]]
            with pytest.raises(PgError) as exc:
                client.query("SELECT v FROM items_aa")
            assert exc.value.code == "42P01"
        finally:
            client.close()
    finally:
        server.stop()


def test_instance_routing_unknown_names(tmp_path):
    containers = _instance_containers(tmp_path)
    server, port = _routed_server(tmp_path, containers)
    try:
        for name in ("zz", "aa/nope", "../etc", "aa/../../bb"):
            with pytest.raises(PgError) as exc:
                PGClient(port, database=name)
            assert exc.value.code == "3D000", name
    finally:
        server.stop()


def test_instance_pg_database_lists_branches(tmp_path):
    containers = _instance_containers(tmp_path)
    containers["aa"].copy_database("main", "branch1")
    server, port = _routed_server(tmp_path, containers)
    try:
        client = PGClient(port, database="aa")
        try:
            _c, rows, _t = client.query(
                "SELECT datname FROM pg_database ORDER BY datname")
            assert [r[0] for r in rows] == [b"aa", b"aa/branch1"]
        finally:
            client.close()
    finally:
        server.stop()


def test_instance_branch_write_isolated(tmp_path):
    """A write on a branch does not touch main (copy-on-write fork)."""
    containers = _instance_containers(tmp_path)
    containers["aa"].copy_database("main", "branch1")
    server, port = _routed_server(tmp_path, containers)
    try:
        client = PGClient(port, database="aa/branch1")
        try:
            client.query("INSERT INTO items_aa (v) VALUES ('branch-row')")
        finally:
            client.close()
        client = PGClient(port, database="aa")
        try:
            _c, rows, _t = client.query("SELECT v FROM items_aa ORDER BY id")
            assert [r[0] for r in rows] == [b"aa-row"]
        finally:
            client.close()
        client = PGClient(port, database="aa/branch1")
        try:
            _c, rows, _t = client.query("SELECT v FROM items_aa ORDER BY id")
            assert [r[0] for r in rows] == [b"aa-row", b"branch-row"]
        finally:
            client.close()
    finally:
        server.stop()


def test_root_prefix_router(tmp_path):
    """Instance mode with an fs:// store root: containers are opened
    lazily at <root>/<instance>."""
    root = tmp_path / "root"
    for name in ("aa", "bb"):
        store = FileSystemBackend(str(root / name))
        c = Container(store, cache=BlockCache(str(tmp_path / f"{name}-cache")),
                      name=name)
        c.create()
        local = tmp_path / f"{name}.sqlite"
        conn = sqlite3.connect(local)
        conn.execute(f"CREATE TABLE items_{name} (id INTEGER PRIMARY KEY, "
                     "v TEXT)")
        conn.execute(f"INSERT INTO items_{name} (v) VALUES ('{name}-row')")
        conn.commit()
        conn.close()
        c.upload_database(str(local), "main")
    router = RootPrefixRouter(f"fs://{root}", str(tmp_path / "router-cache"))
    backend = Backend(None, str(tmp_path / "snaps"), auth="trust",
                      router=router)
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    try:
        client = PGClient(port, database="aa")
        try:
            _c, rows, _t = client.query("SELECT v FROM items_aa")
            assert rows == [[b"aa-row"]]
        finally:
            client.close()
        client = PGClient(port, database="bb")
        try:
            _c, rows, _t = client.query("SELECT v FROM items_bb")
            assert rows == [[b"bb-row"]]
        finally:
            client.close()
        with pytest.raises(PgError) as exc:
            PGClient(port, database="zz")
        assert exc.value.code == "3D000"
    finally:
        server.stop()
