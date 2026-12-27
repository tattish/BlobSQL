"""PostgreSQL wire protocol v3 frontend for blobsql (phase 1).

Implements: startup packet negotiation (SSL/GSS refused, protocol 3.0),
trust / cleartext / MD5 password authentication, the simple query protocol
(single- and multi-statement queries, one implicit transaction per Query
message), text-format results with PostgreSQL type OIDs, and PostgreSQL
error responses with SQLSTATE codes.

Reads run on the blobsql read path (no lease, snapshot cache); writes run
on the serverless write path, so durability is entirely the object store's
and this process holds no authoritative state.

Not yet implemented (later phases): the extended query protocol
(Parse/Bind/Describe/Execute - psycopg3's default way of executing),
explicit transactions (BEGIN/COMMIT), COPY, and pg_catalog /
information_schema emulation. Statements using them receive a clear
0A000 (feature_not_supported) error. psql works against this phase; 
psycopg3 needs the extended protocol.

Type mapping (SQLite value -> PostgreSQL OID, text format):
int -> int8 (20), float -> float8 (701), str -> text (25),
bytes -> bytea (17, "\\x" hex encoding), NULL -> text with length -1.
Column OIDs are inferred from the first non-NULL value of each column;
columns of empty result sets are reported as text.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import socket
import sqlite3
import struct

from ..engine import LeaseError, WriteConflict
from . import Backend, Result, UnknownDatabase, UnsupportedStatement

PROTO_V3 = 196608  # 3.0 << 16
SSL_REQUEST = 80877103
GSS_REQUEST = 80877104
CANCEL_REQUEST = 80877102

# PostgreSQL type OIDs (subset)
OID_BOOL = 16
OID_BYTEA = 17
OID_INT8 = 20
OID_TEXT = 25
OID_FLOAT8 = 701

_TYPLEN = {OID_BOOL: 1, OID_BYTEA: -1, OID_INT8: 8, OID_TEXT: -1, OID_FLOAT8: 8}


class _Fail(Exception):
    """Abort the connection after an error response was sent."""


def _pg_error(exc: Exception) -> tuple[str, str]:
    """Map an exception to (SQLSTATE, message)."""
    if isinstance(exc, UnknownDatabase):
        return "3D000", f'database "{exc}" does not exist'
    if isinstance(exc, UnsupportedStatement):
        return "0A000", str(exc)
    if isinstance(exc, WriteConflict):
        return "40001", f"serialization failure: {exc}"
    if isinstance(exc, LeaseError):
        return "55P03", f"lock not available: {exc}"
    if isinstance(exc, sqlite3.IntegrityError):
        msg = str(exc)
        upper = msg.upper()
        if "UNIQUE" in upper:
            return "23505", msg
        if "FOREIGN KEY" in upper:
            return "23503", msg
        if "NOT NULL" in upper:
            return "23502", msg
        return "23000", msg
    if isinstance(exc, sqlite3.OperationalError):
        msg = str(exc)
        if "syntax error" in msg:
            return "42601", msg
        if "no such table" in msg:
            return "42P01", msg
        if "no such column" in msg:
            return "42703", msg
        if "readonly" in msg or "read-only" in msg:
            return "25006", msg
        return "42000", msg
    if isinstance(exc, sqlite3.Error):
        return "XX000", str(exc)
    return "XX000", f"{type(exc).__name__}: {exc}"


def _encode_value(value, oid: int) -> bytes:
    """Encode a Python value in PostgreSQL text format for the given OID."""
    if oid == OID_BYTEA and isinstance(value, (bytes, bytearray, memoryview)):
        return b"\\x" + bytes(value).hex().encode()
    if oid == OID_FLOAT8:
        return repr(float(value)).encode()
    if oid == OID_INT8:
        return str(int(value)).encode()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    return str(value).encode("utf-8")


def _infer_oids(res: Result) -> list[int]:
    """Infer a PostgreSQL type OID per column from the first non-NULL value."""
    oids: list[int] = []
    for i in range(len(res.columns)):
        oid = OID_TEXT
        for row in res.rows:
            value = row[i] if i < len(row) else None
            if value is None:
                continue
            if isinstance(value, bool):
                oid = OID_BOOL
            elif isinstance(value, int):
                oid = OID_INT8
            elif isinstance(value, float):
                oid = OID_FLOAT8
            elif isinstance(value, (bytes, bytearray, memoryview)):
                oid = OID_BYTEA
            break
        oids.append(oid)
    return oids


class PGHandler:
    """PostgreSQL wire protocol v3 connection handler (simple protocol).

    Instantiated per connection as ``PGHandler(sock, backend)``; ``run()``
    serves until the client terminates or the connection drops.
    """

    def __init__(self, sock: socket.socket, backend: Backend):
        self.sock = sock
        self.backend = backend
        self.user = ""
        self.database = ""

    # -- framing ---------------------------------------------------------------

    def _read_exactly(self, n: int) -> bytes:
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise EOFError
            buf += chunk
        return buf

    def _read_message(self) -> tuple[bytes, bytes]:
        """Read one frontend message; returns (type byte, payload)."""
        header = self._read_exactly(5)
        mtype = header[:1]
        (length,) = struct.unpack("!I", header[1:5])
        if length < 4:
            raise EOFError
        payload = self._read_exactly(length - 4) if length > 4 else b""
        return mtype, payload

    def _send(self, mtype: bytes, payload: bytes = b"") -> None:
        self.sock.sendall(mtype + struct.pack("!I", len(payload) + 4) + payload)

    def _send_str(self, mtype: bytes, s: str) -> None:
        self._send(mtype, s.encode("utf-8") + b"\x00")

    def _error(self, code: str, message: str, severity: str = "ERROR") -> None:
        payload = b"S" + severity.encode() + b"\x00"
        payload += b"C" + code.encode() + b"\x00"
        payload += b"M" + message.encode("utf-8", "replace") + b"\x00"
        payload += b"\x00"
        self._send(b"E", payload)

    def _ready(self, status: bytes = b"I") -> None:
        self._send(b"Z", status)

    # -- lifecycle ---------------------------------------------------------------

    def run(self) -> None:
        try:
            params = self._startup()
            if params is None:
                return  # cancel request
            self._authenticate(params)
            self._send_startup_params()
            self._message_loop()
        except (EOFError, ConnectionResetError, BrokenPipeError, OSError):
            return  # client went away
        except _Fail:
            return  # error response already sent

    def _startup(self) -> dict[str, str] | None:
        """Read startup packets; returns the parameters, or None to close."""
        while True:
            header = self._read_exactly(8)
            length, code = struct.unpack("!II", header)
            if code in (SSL_REQUEST, GSS_REQUEST):
                self.sock.sendall(b"N")  # no SSL / no GSSAPI encryption
                continue
            if code == CANCEL_REQUEST:
                return None
            if code != PROTO_V3:
                self._error("0A000",
                            f"unsupported frontend protocol "
                            f"{code >> 16}.{code & 0xFFFF}", severity="FATAL")
                raise _Fail()
            payload = self._read_exactly(length - 8)
            tokens = payload.split(b"\x00")
            params: dict[str, str] = {}
            it = iter(tokens)
            for name in it:
                if not name:
                    break
                value = next(it, b"")
                params[name.decode("utf-8", "replace")] = \
                    value.decode("utf-8", "replace")
            return params

    def _authenticate(self, params: dict[str, str]) -> None:
        self.user = params.get("user", "")
        self.database = params.get("database") or self.user
        if not self.user:
            self._error("28000", "no PostgreSQL user name specified in "
                                 "startup packet", severity="FATAL")
            raise _Fail()
        auth = self.backend.auth
        if auth == "trust":
            self._send(b"R", struct.pack("!I", 0))  # AuthenticationOk
        elif auth == "password":
            self._send(b"R", struct.pack("!I", 3))  # cleartext request
            password = self._read_password()
            if not self.backend.check_password(self.user, password):
                self._auth_failed()
            self._send(b"R", struct.pack("!I", 0))
        elif auth == "md5":
            salt = os.urandom(4)
            self._send(b"R", struct.pack("!I", 5) + salt)
            response = self._read_password()
            expected = self._md5_response(
                self.user, self.backend.password_for(self.user) or "", salt)
            if not hmac.compare_digest(response, expected):
                self._auth_failed()
            self._send(b"R", struct.pack("!I", 0))
        if not self.backend.has_database(self.database):
            self._error("3D000", f'database "{self.database}" does not exist',
                        severity="FATAL")
            raise _Fail()

    def _read_password(self) -> str:
        mtype, payload = self._read_message()
        if mtype != b"p":
            self._error("08004", "expected a password message",
                        severity="FATAL")
            raise _Fail()
        return payload.rstrip(b"\x00").decode("utf-8", "replace")

    def _auth_failed(self) -> None:
        self._error("28P01",
                    f'password authentication failed for user "{self.user}"',
                    severity="FATAL")
        raise _Fail()

    @staticmethod
    def _md5_response(user: str, password: str, salt: bytes) -> str:
        inner = hashlib.md5((password + user).encode()).hexdigest()
        outer = hashlib.md5(inner.encode() + salt).hexdigest()
        return "md5" + outer

    def _send_startup_params(self) -> None:
        for name, value in (
            ("server_version", "16.0"),
            ("server_encoding", "UTF8"),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, MDY"),
            ("integer_datetimes", "on"),
            ("standard_conforming_strings", "on"),
        ):
            self._send(b"S", name.encode() + b"\x00" + value.encode() + b"\x00")
        self._send(b"K", struct.pack(
            "!II", os.getpid() & 0x7FFFFFFF,
            int.from_bytes(os.urandom(4), "big")))
        self._ready()

    # -- message loop ------------------------------------------------------------

    def _message_loop(self) -> None:
        while True:
            mtype, payload = self._read_message()
            if mtype == b"X":  # Terminate
                return
            if mtype == b"Q":  # Query (simple protocol)
                self._simple_query(payload.rstrip(b"\x00").decode("utf-8", "replace"))
            elif mtype == b"p":
                self._error("08004", "unexpected password message")
                self._ready()
            else:
                # Parse/Bind/Describe/Execute/Sync/COPY... - extended protocol
                self._error("0A000",
                            "extended query protocol is not supported yet "
                            "(blobsql serve phase 1 serves the simple query "
                            "protocol; use psql or a simple-protocol client)")
                while True:  # discard until Sync, then ReadyForQuery
                    t, _ = self._read_message()
                    if t == b"S":
                        break
                    if t == b"X":
                        return
                self._ready()

    def _simple_query(self, sql: str) -> None:
        if not sql.strip():
            self._send(b"I")  # EmptyQueryResponse
            self._ready()
            return
        try:
            results = self.backend.execute(self.database, self.user, sql)
        except Exception as exc:
            code, message = _pg_error(exc)
            self._error(code, message)
            self._ready()
            return
        if not results:
            self._send(b"I")  # EmptyQueryResponse
            self._ready()
            return
        for res in results:
            self._send_result(res)
        self._ready()

    def _send_result(self, res: Result) -> None:
        if res.columns:
            oids = _infer_oids(res)
            payload = struct.pack("!h", len(res.columns))
            for name, oid in zip(res.columns, oids):
                payload += name.encode("utf-8") + b"\x00"
                payload += struct.pack("!IhIhih", 0, 0, oid,
                                       _TYPLEN.get(oid, -1), -1, 0)
            self._send(b"T", payload)
            for row in res.rows:
                payload = struct.pack("!h", len(row))
                for i, value in enumerate(row):
                    if value is None:
                        payload += struct.pack("!i", -1)
                    else:
                        oid = oids[i] if i < len(oids) else OID_TEXT
                        data = _encode_value(value, oid)
                        payload += struct.pack("!i", len(data)) + data
                self._send(b"D", payload)
        self._send_str(b"C", res.tag)
