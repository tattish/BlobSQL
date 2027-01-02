"""PostgreSQL wire protocol v3 frontend for blobsql (phases 1-3).

Implements: startup packet negotiation (SSL/GSS refused, protocol 3.0),
trust / cleartext / MD5 / SCRAM-SHA-256 password authentication, a
CONNECT-grant authorize hook, database routing (single-container mode or
instance mode: ``instance`` -> container's main database,
``instance/branch`` -> branch database), the simple query protocol and
the extended query protocol (Parse/Bind/Describe/Execute/Sync - what
psycopg3 uses by default) with $n parameters, explicit transactions
(BEGIN/COMMIT/ROLLBACK, SAVEPOINT passthrough, failed-transaction state),
COPY FROM STDIN (text and binary formats) / COPY TO STDOUT, pg_catalog / information_schema
emulation, text-format results with PostgreSQL type OIDs, and
PostgreSQL error responses with SQLSTATE codes.

Reads run on the blobsql read path (no lease, snapshot cache); writes run
on the serverless write path, so durability is entirely the object store's
and this process holds no authoritative state. An explicit transaction
holds one write session (and its lease) for the whole BEGIN..COMMIT span -
safe in the single-writer topology this frontend targets. With the backend
in WAL mode (``serve --wal``), writes append WAL entries instead (no
lease, no manifest CAS): autocommit writes retry snapshot races
internally, and an explicit transaction commits optimistically, failing
with SQLSTATE 40001 when a concurrent writer raced its COMMIT.

Not yet implemented (later phases): binary result formats, RETURNING,
schema-qualified names.

Type mapping (SQLite value -> PostgreSQL OID, text format):
int -> int8 (20), float -> float8 (701), str -> text (25),
bytes -> bytea (17, "\\x" hex encoding), NULL -> text with length -1.
Column OIDs come from the source columns' declared types where the
statement shape is resolvable (simple single-table SELECTs), with value
inference (first non-NULL value) as the fallback for expressions, joins
and empty result sets of unresolvable shapes. Special types with real
wire<->storage conversion (uuid -> blob16) live in codecs.py, one codec
each, consulted on both the parameter and the result path. Array types
(JSON storage, text and binary formats) live in arrays.py and register
into the same codec registry from this module.
"""

from __future__ import annotations

import hashlib
import hmac
import datetime as dt
import os
import re
import socket
import sqlite3
import struct

from ..engine import LeaseError, WriteConflict
from ..writer import WalSnapshotStale
from . import (Backend, BadCopyFormat, ConnectionState,
               InsufficientPrivilege, Result, ServeError, UnknownDatabase,
               UnsupportedStatement, first_keyword, parse_copy_from_stdin,
               parse_copy_to_stdout)
from .codecs import OID_UUID, SPECIAL_CODECS
from .arrays import ARRAY_CODECS, ARRAY_OID_TO_ELEM
from .scram import MECHANISM as SCRAM_MECHANISM
from .scram import ScramError, ScramServerSession

# Array codecs (serve/arrays.py) register into the shared codecs.py
# registry here: arrays.py imports codecs.py, so the update cannot live
# in codecs.py itself without an import cycle. The dict is shared by
# reference - every consult site (decode_param, _encode_value,
# _encode_binary_value) sees the update.
SPECIAL_CODECS.update(ARRAY_CODECS)

PROTO_V3 = 196608  # 3.0 << 16
SSL_REQUEST = 80877103
GSS_REQUEST = 80877104
CANCEL_REQUEST = 80877102

# PostgreSQL type OIDs (subset)
OID_BOOL = 16
OID_BYTEA = 17
OID_INT8 = 20
OID_INT2 = 21
OID_INT4 = 23
OID_TEXT = 25
OID_FLOAT4 = 700
OID_FLOAT8 = 701
OID_VARCHAR = 1043
OID_DATE = 1082
OID_TIMESTAMP = 1114
OID_TIMESTAMPTZ = 1184
OID_NUMERIC = 1700
OID_JSONB = 3802

_TYPLEN = {OID_BOOL: 1, OID_BYTEA: -1, OID_INT2: 2, OID_INT4: 4, OID_INT8: 8,
           OID_TEXT: -1, OID_FLOAT4: 4, OID_FLOAT8: 8, OID_VARCHAR: -1,
           OID_NUMERIC: -1, OID_DATE: 4, OID_TIMESTAMP: 8, OID_TIMESTAMPTZ: 8,
           OID_UUID: 16, OID_JSONB: -1}

_INT_OIDS = {OID_INT2, OID_INT4, OID_INT8}
_FLOAT_OIDS = {OID_FLOAT4, OID_FLOAT8, OID_NUMERIC}
_STRING_OIDS = {OID_TEXT, OID_VARCHAR, OID_JSONB, OID_DATE,
                OID_TIMESTAMP, OID_TIMESTAMPTZ}


class ProtocolViolation(ServeError):
    sqlstate = "08004"


class InvalidStatementName(ServeError):
    sqlstate = "26000"


class InvalidCursorName(ServeError):
    sqlstate = "34000"


class _Fail(Exception):
    """Abort the connection after an error response was sent."""


def _pg_error(exc: Exception) -> tuple[str, str]:
    """Map an exception to (SQLSTATE, message)."""
    if isinstance(exc, ServeError):
        return exc.sqlstate, str(exc)
    if isinstance(exc, WriteConflict):
        return "40001", f"serialization failure: {exc}"
    if isinstance(exc, WalSnapshotStale):
        # WAL mode: an explicit transaction's COMMIT raced a concurrent
        # writer. The transaction is rolled back; the client retries the
        # whole transaction, as with PostgreSQL serializable isolation.
        return "40001", ("could not serialize access due to concurrent "
                         "update; retry the whole transaction")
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


def translate_params(sql: str) -> tuple[str, list[int], bool]:
    """Replace $n placeholders (outside quotes/comments) with ?.

    Returns (translated sql, slots, has_returning) where slots[i] is the
    0-based parameter index feeding the i-th ? placeholder, and
    has_returning flags a RETURNING keyword outside quotes (unsupported).
    """
    out: list[str] = []
    slots: list[int] = []
    has_returning = False
    word = ""
    i = 0
    n = len(sql)
    state: str | None = None

    def flush_word() -> None:
        nonlocal word, has_returning
        if word and word.upper() == "RETURNING":
            has_returning = True
        word = ""

    while i < n:
        ch = sql[i]
        if state is None:
            if ch in "'\"":
                flush_word()
                state = ch
                out.append(ch)
                i += 1
            elif ch == "-" and sql[i + 1:i + 2] == "-":
                flush_word()
                state = "--"
                out.append(ch)
                i += 1
            elif ch == "/" and sql[i + 1:i + 2] == "*":
                flush_word()
                state = "/*"
                out.append(ch)
                i += 1
            elif ch == "$":
                flush_word()
                j = i + 1
                num = ""
                while j < n and sql[j].isdigit():
                    num += sql[j]
                    j += 1
                if num:
                    out.append("?")
                    slots.append(int(num) - 1)
                    i = j
                    continue
                out.append(ch)
                i += 1
            elif ch.isalpha() or ch == "_":
                word += ch
                out.append(ch)
                i += 1
            else:
                flush_word()
                out.append(ch)
                i += 1
        elif state in ("'", '"'):
            out.append(ch)
            if ch == state:
                if sql[i + 1:i + 2] == state:  # escaped quote '' or ""
                    out.append(state)
                    i += 2
                    continue
                state = None
            i += 1
        elif state == "--":
            out.append(ch)
            if ch == "\n":
                state = None
            i += 1
        else:  # /* ... */
            out.append(ch)
            if ch == "*" and sql[i + 1:i + 2] == "/":
                out.append("/")
                i += 2
                state = None
                continue
            i += 1
    flush_word()
    return "".join(out), slots, has_returning


def decode_param(raw: bytes | None, fmt: int, oid: int):
    """Decode one Bind parameter value (text or binary format) to Python."""
    if raw is None:
        return None
    codec = SPECIAL_CODECS.get(oid)
    if codec is not None:
        return codec.decode_param(raw, fmt)
    if fmt == 0:  # text
        s = raw.decode("utf-8", "replace")
        if oid in _INT_OIDS:
            return int(s)
        if oid in _FLOAT_OIDS:
            return float(s)
        if oid == OID_BOOL:
            return s.lower() in ("t", "true", "1", "on")
        if oid == OID_BYTEA:
            if s.startswith("\\x"):
                return bytes.fromhex(s[2:])
            return s.encode("latin-1")
        return s
    # binary
    if oid == OID_BOOL:
        return raw[0] != 0
    if oid == OID_INT2:
        return struct.unpack("!h", raw)[0]
    if oid == OID_INT4:
        return struct.unpack("!i", raw)[0]
    if oid == OID_INT8:
        return struct.unpack("!q", raw)[0]
    if oid == OID_FLOAT4:
        return struct.unpack("!f", raw)[0]
    if oid == OID_FLOAT8:
        return struct.unpack("!d", raw)[0]
    if oid == OID_BYTEA:
        return bytes(raw)
    if oid in _STRING_OIDS or oid == 0:
        return raw.decode("utf-8", "replace")
    raise UnsupportedStatement(
        f"binary parameter format for type OID {oid} is not supported yet")


def _encode_value(value, oid: int) -> bytes:
    """Encode a Python value in PostgreSQL text format for the given OID."""
    codec = SPECIAL_CODECS.get(oid)
    if codec is not None:
        return codec.encode_text(value)
    if oid == OID_BOOL:
        # PostgreSQL bool text output is 't'/'f' (SQLite stores 0/1)
        return b"t" if value else b"f"
    if oid == OID_BYTEA and isinstance(value, (bytes, bytearray, memoryview)):
        return b"\\x" + bytes(value).hex().encode()
    if oid == OID_FLOAT8:
        return repr(float(value)).encode()
    if oid in _INT_OIDS:
        return str(int(value)).encode()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    return str(value).encode("utf-8")


def _encode_binary_value(value, oid: int) -> bytes:
    """Encode a Python value in PostgreSQL binary format for the given OID."""
    codec = SPECIAL_CODECS.get(oid)
    if codec is not None:
        return codec.encode_binary(value)
    if oid == OID_BOOL:
        return b"\x01" if value else b"\x00"
    if oid == OID_INT2:
        return struct.pack("!h", int(value))
    if oid == OID_INT4:
        return struct.pack("!i", int(value))
    if oid == OID_INT8:
        return struct.pack("!q", int(value))
    if oid == 26:  # oid: unsigned int32
        return struct.pack("!I", int(value))
    if oid == OID_FLOAT4:
        return struct.pack("!f", float(value))
    if oid == OID_FLOAT8:
        return struct.pack("!d", float(value))
    if oid == OID_DATE:
        # storage form is the ISO text; binary is int32 days since
        # 2000-01-01 (the PostgreSQL date epoch)
        day = dt.date.fromisoformat(str(value).strip()[:10])
        return struct.pack("!i", (day - dt.date(2000, 1, 1)).days)
    if oid == OID_BYTEA and isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    return str(value).encode("utf-8")


# OIDs whose binary result encoding is correct above (text-like types
# send their UTF-8 bytes, as in PostgreSQL). Anything else - numeric's
# digit-array form, json (no binary format in PostgreSQL either) - is
# refused loudly at DataRow time rather than silently misencoded.
# Array OIDs join via their codecs in serve/arrays.py.
_BINARY_RESULT_OIDS = frozenset({
    OID_BOOL, OID_BYTEA, OID_INT2, OID_INT4, OID_INT8, 26, 19,
    OID_FLOAT4, OID_FLOAT8, OID_TEXT, OID_VARCHAR, OID_DATE,
    OID_TIMESTAMP, OID_TIMESTAMPTZ, OID_UUID, OID_JSONB,
}) | frozenset(ARRAY_OID_TO_ELEM)


def _infer_oids(columns: list[str], rows: list[tuple]) -> list[int]:
    """Infer a PostgreSQL type OID per column from the first non-NULL value."""
    oids: list[int] = []
    for i in range(len(columns)):
        oid = OID_TEXT
        for row in rows:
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


def _resolve_oids(columns: list[str], rows: list[tuple],
                  col_oids: list[int | None] | None) -> list[int]:
    """Per-column OIDs: declared-type OIDs where the backend resolved
    them, value inference everywhere else."""
    inferred = _infer_oids(columns, rows)
    if not col_oids:
        return inferred
    out: list[int] = []
    for i in range(len(columns)):
        declared = col_oids[i] if i < len(col_oids) else None
        out.append(declared if declared is not None else inferred[i])
    return out


# PostgreSQL binary COPY format signature (also used to encode COPY TO).
_COPY_BINARY_SIGNATURE = b"PGCOPY\n\xff\r\n\x00"

# OIDs whose binary wire decoding is well-defined here (decode_param with
# fmt=1 + the codecs registry). date is excluded: its real binary form
# (int32 days) has no codec yet, and silently misdecoding it would
# corrupt data. numeric (complex binary form) likewise. timestamp/
# timestamptz join via their codecs (int64 µs since 2000-01-01,
# translated to the int64-µs-since-1970 storage form). jsonb joins via
# its codec (version byte + UTF-8 JSON text); json (OID 114) has no
# binary format in PostgreSQL either and is refused by its codec.
# Array OIDs join from serve/arrays.py (binary format implemented there).
_BINARY_COPY_OIDS = frozenset({
    OID_BOOL, OID_BYTEA, OID_INT2, OID_INT4, OID_INT8, OID_TEXT,
    OID_FLOAT4, OID_FLOAT8, OID_VARCHAR, OID_UUID, OID_JSONB,
    OID_TIMESTAMP, OID_TIMESTAMPTZ,
}) | frozenset(ARRAY_OID_TO_ELEM)


def parse_copy_binary(data: bytes, oids: list[int]) -> list[tuple]:
    """Decode PostgreSQL binary-format COPY data into Python rows.

    Layout: signature, int32 flags, then per row an int16 field count
    (-1 trailer), and per field an int32 length (-1 NULL) + raw bytes in
    the type's binary wire format. This is what DuckDB's postgres writer
    sends for COPY ... FROM STDIN (FORMAT BINARY). Column OIDs come from
    the backend's catalog mapping (Backend.copy_column_oids).
    """
    if not data.startswith(_COPY_BINARY_SIGNATURE):
        raise BadCopyFormat("invalid binary COPY data: bad signature")
    pos = len(_COPY_BINARY_SIGNATURE)
    ncols = len(oids)
    rows: list[tuple] = []
    try:
        (flags,) = struct.unpack("!I", data[pos:pos + 4])
        pos += 4
        if flags & 0x00010000:
            raise UnsupportedStatement(
                "binary COPY with OIDs is not supported")
        (extlen,) = struct.unpack("!I", data[pos:pos + 4])
        pos += 4 + extlen  # skip the (usually empty) extensions area
        while True:
            (nfields,) = struct.unpack("!h", data[pos:pos + 2])
            pos += 2
            if nfields == -1:
                break  # trailer
            if nfields != ncols:
                raise BadCopyFormat(
                    f"COPY row has {nfields} fields, expected {ncols}")
            row: list = []
            for i in range(nfields):
                (ln,) = struct.unpack("!i", data[pos:pos + 4])
                pos += 4
                if ln == -1:
                    row.append(None)
                    continue
                raw = data[pos:pos + ln]
                pos += ln
                oid = oids[i]
                if oid not in _BINARY_COPY_OIDS:
                    raise UnsupportedStatement(
                        f"binary COPY for type OID {oid} is not supported "
                        f"yet (column {i + 1})")
                row.append(decode_param(raw, 1, oid))
            rows.append(tuple(row))
    except struct.error:
        raise BadCopyFormat(
            "invalid binary COPY data: truncated") from None
    return rows


class PGHandler:
    """PostgreSQL wire protocol v3 connection handler.

    Instantiated per connection as ``PGHandler(sock, backend)``; ``run()``
    serves until the client terminates or the connection drops.
    """

    def __init__(self, sock: socket.socket, backend: Backend):
        self.sock = sock
        self.backend = backend
        self.user = ""
        self.database = ""
        self.resolved = None
        self.state: ConnectionState | None = None
        self.prepared: dict[str, dict] = {}
        self.portals: dict[str, dict] = {}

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

    def _ready(self) -> None:
        status = self.state.status() if self.state is not None else b"I"
        self._send(b"Z", status)

    # -- lifecycle ---------------------------------------------------------------

    def run(self) -> None:
        try:
            params = self._startup()
            if params is None:
                return  # cancel request
            self._authenticate(params)
            self.state = ConnectionState(self.backend, self.resolved,
                                         self.user)
            self._send_startup_params()
            self._message_loop()
        except (EOFError, ConnectionResetError, BrokenPipeError, OSError):
            return  # client went away
        except _Fail:
            return  # error response already sent
        finally:
            if self.state is not None:
                self.state.close()  # connection drop rolls back open transactions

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
        elif auth == "scram":
            self._scram_auth()
        # CONNECT grant (default allow), then database resolution. Both
        # failures are FATAL: the connection is not usable either way.
        try:
            self.backend.authorize(self.user, self.database)
        except InsufficientPrivilege as exc:
            self._error(exc.sqlstate, str(exc), severity="FATAL")
            raise _Fail()
        try:
            self.resolved = self.backend.resolve(self.database)
        except UnknownDatabase as exc:
            self._error(exc.sqlstate, str(exc), severity="FATAL")
            raise _Fail()

    def _scram_auth(self) -> None:
        """SCRAM-SHA-256 exchange (RFC 5802/7677, no channel binding)."""
        self._send(b"R", struct.pack("!I", 10)  # AuthenticationSASL
                   + SCRAM_MECHANISM.encode() + b"\x00\x00")
        mtype, payload = self._read_message()
        if mtype != b"p":
            self._error("08004", "expected a SASL initial response",
                        severity="FATAL")
            raise _Fail()
        mech, _, rest = payload.partition(b"\x00")
        if mech.decode("utf-8", "replace") != SCRAM_MECHANISM:
            self._error("0A000", f"unsupported SASL mechanism: {mech!r}",
                        severity="FATAL")
            raise _Fail()
        if len(rest) < 4:
            self._error("08004", "malformed SASL initial response",
                        severity="FATAL")
            raise _Fail()
        (n,) = struct.unpack("!i", rest[:4])
        if n < 0 or len(rest) < 4 + n:
            self._error("08004", "malformed SASL initial response",
                        severity="FATAL")
            raise _Fail()
        client_first = rest[4:4 + n].decode("utf-8", "replace")
        # None verifier (unknown user) -> mock exchange failing at the proof
        session = ScramServerSession(self.backend.scram_verifier(self.user))
        try:
            server_first = session.start(client_first)
        except ScramError as exc:
            self._error("28P01", str(exc), severity="FATAL")
            raise _Fail()
        self._send(b"R", struct.pack("!I", 11)  # AuthenticationSASLContinue
                   + server_first.encode())
        mtype, payload = self._read_message()
        if mtype != b"p":
            self._error("08004", "expected a SASL response",
                        severity="FATAL")
            raise _Fail()
        client_final = payload.rstrip(b"\x00").decode("utf-8", "replace")
        try:
            server_final = session.finish(client_final)
        except ScramError:
            self._auth_failed()
        self._send(b"R", struct.pack("!I", 12)  # AuthenticationSASLFinal
                   + server_final.encode())
        self._send(b"R", struct.pack("!I", 0))  # AuthenticationOk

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
        skip_until_sync = False
        while True:
            mtype, payload = self._read_message()
            if mtype == b"X":  # Terminate
                return
            if skip_until_sync:
                if mtype == b"S":  # Sync
                    skip_until_sync = False
                    self._ready()
                continue
            try:
                if mtype == b"Q":  # Query (simple protocol)
                    self._simple_query(
                        payload.rstrip(b"\x00").decode("utf-8", "replace"))
                elif mtype == b"P":
                    self._msg_parse(payload)
                elif mtype == b"B":
                    self._msg_bind(payload)
                elif mtype == b"D":
                    self._msg_describe(payload)
                elif mtype == b"E":
                    self._msg_execute(payload)
                elif mtype == b"S":  # Sync
                    self._ready()
                elif mtype == b"H":  # Flush (we always send immediately)
                    pass
                elif mtype == b"C":
                    self._msg_close(payload)
                elif mtype == b"p":
                    raise ProtocolViolation("unexpected password message")
                else:
                    raise UnsupportedStatement(
                        f"unsupported frontend message type {mtype!r}")
            except Exception as exc:
                code, message = _pg_error(exc)
                self._error(code, message)
                if self.state is not None and self.state.in_tx:
                    self.state.tx_failed = True
                if mtype == b"Q":
                    self._ready()
                else:
                    skip_until_sync = True

    # -- simple query protocol ----------------------------------------------------

    def _simple_query(self, sql: str) -> None:
        if not sql.strip():
            self._send(b"I")  # EmptyQueryResponse
            self._ready()
            return
        copy_to = parse_copy_to_stdout(sql)
        if copy_to is not None:
            self._copy_to_simple(*copy_to)
            return
        copy = parse_copy_from_stdin(sql)
        if copy is not None:
            self._copy_simple(*copy)
            return
        results = self.backend.execute_batch(self.state, sql)
        if not results:
            self._send(b"I")  # EmptyQueryResponse
        else:
            for res in results:
                self._send_result(res)
        self._ready()

    def _send_result(self, res: Result) -> None:
        """Simple protocol: RowDescription + DataRows + CommandComplete."""
        if res.columns:
            oids = _resolve_oids(res.columns, res.rows, res.col_oids)
            self._send_row_description(res.columns, oids)
            self._send_data_rows(res.rows, oids)
        self._send_str(b"C", res.tag)

    # -- extended query protocol --------------------------------------------------

    def _msg_parse(self, payload: bytes) -> None:
        name_b, rest = payload.split(b"\x00", 1)
        query_b, rest = rest.split(b"\x00", 1)
        (nparams,) = struct.unpack("!h", rest[:2])
        oids = [struct.unpack("!I", rest[2 + 4 * i:6 + 4 * i])[0]
                for i in range(max(nparams, 0))]
        name = name_b.decode()
        sql = query_b.decode("utf-8", "replace")
        translated, slots, has_returning = translate_params(sql)
        if has_returning:
            raise UnsupportedStatement("RETURNING is not supported yet")
        n_slots = (max(slots) + 1) if slots else 0
        param_oids = list(oids[:n_slots])
        param_oids += [0] * (n_slots - len(param_oids))
        self.prepared[name] = {"sql": translated, "orig": sql,
                               "slots": slots, "param_oids": param_oids}
        self._send(b"1")  # ParseComplete

    def _msg_bind(self, payload: bytes) -> None:
        off = 0

        def read_cstr() -> str:
            nonlocal off
            end = payload.index(b"\x00", off)
            s = payload[off:end].decode("utf-8", "replace")
            off = end + 1
            return s

        def read_i16() -> int:
            nonlocal off
            v = struct.unpack("!h", payload[off:off + 2])[0]
            off += 2
            return v

        def read_i32() -> int:
            nonlocal off
            v = struct.unpack("!i", payload[off:off + 4])[0]
            off += 4
            return v

        portal_name = read_cstr()
        stmt_name = read_cstr()
        stmt = self.prepared.get(stmt_name)
        if stmt is None:
            raise InvalidStatementName(
                f'prepared statement "{stmt_name}" does not exist')
        fmts = [read_i16() for _ in range(max(read_i16(), 0))]

        def fmt_for(i: int) -> int:
            if len(fmts) == 1:
                return fmts[0]
            return fmts[i] if i < len(fmts) else 0

        values: list[bytes | None] = []
        for _ in range(max(read_i16(), 0)):
            ln = read_i32()
            if ln == -1:
                values.append(None)
            else:
                values.append(payload[off:off + ln])
                off += ln
        result_fmts = [read_i16() for _ in range(max(read_i16(), 0))]
        param_oids = stmt["param_oids"]
        decoded = []
        for i, raw in enumerate(values):
            oid = param_oids[i] if i < len(param_oids) else 0
            decoded.append(decode_param(raw, fmt_for(i), oid))
        self.portals[portal_name] = {"stmt": stmt_name, "params": decoded,
                                     "result_fmts": result_fmts}
        self._send(b"2")  # BindComplete

    def _msg_describe(self, payload: bytes) -> None:
        kind = payload[:1]
        name = payload[1:].rstrip(b"\x00").decode("utf-8", "replace")
        if kind == b"S":  # statement
            stmt = self.prepared.get(name)
            if stmt is None:
                raise InvalidStatementName(
                    f'prepared statement "{name}" does not exist')
            n = max(len(stmt["param_oids"]),
                    (max(stmt["slots"]) + 1) if stmt["slots"] else 0)
            oids = [(o or OID_TEXT) for o in stmt["param_oids"]]
            oids += [OID_TEXT] * (n - len(oids))
            self._send(b"t", struct.pack("!h", len(oids)) + b"".join(
                struct.pack("!I", o) for o in oids))  # ParameterDescription
            self._send_description(stmt, [None] * n)
        else:  # portal
            portal = self.portals.get(name)
            if portal is None:
                raise InvalidCursorName(f'portal "{name}" does not exist')
            stmt = self.prepared[portal["stmt"]]
            params = [portal["params"][s] for s in stmt["slots"]]
            self._send_description(stmt, params)

    def _send_description(self, stmt: dict, params: list) -> None:
        """RowDescription (or NoData) for a Describe, by executing reads."""
        sql = stmt["sql"]
        if first_keyword(sql) not in ("SELECT", "WITH", "EXPLAIN", "VALUES",
                                      "SHOW"):
            self._send(b"n")  # NoData
            return
        try:
            described = self.backend.describe(self.state, sql, params)
        except Exception:
            self._send(b"n")
            return
        if not described:
            self._send(b"n")
            return
        cols, sample_rows, col_oids = described
        if not cols:
            self._send(b"n")
            return
        oids = _resolve_oids(cols, sample_rows, col_oids)
        self._send_row_description(cols, oids)

    def _msg_execute(self, payload: bytes) -> None:
        portal_name = payload.split(b"\x00", 1)[0].decode("utf-8", "replace")
        portal = self.portals.get(portal_name)
        if portal is None:
            raise InvalidCursorName(f'portal "{portal_name}" does not exist')
        stmt = self.prepared[portal["stmt"]]
        copy = parse_copy_from_stdin(stmt["orig"])
        if copy is not None:
            self._copy_extended(*copy)
            return
        params = [portal["params"][s] for s in stmt["slots"]]
        results = self.backend.execute_one(self.state, stmt["sql"], params)
        result_fmts = portal.get("result_fmts") or []
        for res in results:
            if res.columns:
                oids = _resolve_oids(res.columns, res.rows, res.col_oids)
                self._send_data_rows(res.rows, oids, result_fmts)
            self._send_str(b"C", res.tag)

    def _msg_close(self, payload: bytes) -> None:
        kind = payload[:1]
        name = payload[1:].rstrip(b"\x00").decode("utf-8", "replace")
        if kind == b"S":
            self.prepared.pop(name, None)
        else:
            self.portals.pop(name, None)
        self._send(b"3")  # CloseComplete

    # -- COPY FROM STDIN ------------------------------------------------------------

    def _send_copy_in_response(self, ncols: int, fmt_code: int = 0) -> None:
        payload = struct.pack("!Bh", fmt_code, ncols)  # overall format
        payload += b"".join(struct.pack("!h", fmt_code) for _ in range(ncols))
        self._send(b"G", payload)  # CopyInResponse

    def _read_copy_data(self) -> tuple[bytes, str | None]:
        """Read CopyData messages until CopyDone/CopyFail.

        Returns (data, fail_message); fail_message is not None on CopyFail.
        """
        chunks: list[bytes] = []
        while True:
            mtype, payload = self._read_message()
            if mtype == b"d":  # CopyData
                chunks.append(payload)
            elif mtype == b"c":  # CopyDone
                return b"".join(chunks), None
            elif mtype == b"f":  # CopyFail
                msg = payload.rstrip(b"\x00").decode("utf-8", "replace")
                return b"".join(chunks), msg
            elif mtype == b"X":
                raise EOFError
            else:
                raise ProtocolViolation(
                    f"unexpected message {mtype!r} during COPY")

    def _skip_to_sync_and_ready(self) -> None:
        """Consume messages until Sync (extended-protocol error path)."""
        while True:
            mtype, _ = self._read_message()
            if mtype == b"S":
                self._ready()
                return
            if mtype == b"X":
                raise EOFError

    def _execute_copy_data(self, table: str, columns: list[str],
                           data: bytes, fmt: str) -> int:
        """Run collected COPY data on the backend; returns the row count."""
        if fmt == "binary":
            oids = self.backend.copy_column_oids(self.state, table, columns)
            rows = parse_copy_binary(data, oids)
            return self.backend.insert_copy_rows(
                self.state, table, columns, rows)
        return self.backend.execute_copy(self.state, table, columns, data)

    def _copy_simple(self, table: str, cols: list[str] | None,
                     fmt: str) -> None:
        """COPY FROM STDIN over the simple query protocol."""
        try:
            columns = self.backend.copy_columns(self.state, table, cols)
        except Exception as exc:
            code, message = _pg_error(exc)
            self._error(code, message)
            self._ready()
            return
        self._send_copy_in_response(len(columns),
                                    1 if fmt == "binary" else 0)
        data, fail_msg = self._read_copy_data()
        if fail_msg is not None:
            self._error("57014", fail_msg or "COPY failed by client")
            self._ready()
            return
        try:
            n = self._execute_copy_data(table, columns, data, fmt)
        except Exception as exc:
            code, message = _pg_error(exc)
            self._error(code, message)
            if self.state.in_tx:
                self.state.tx_failed = True
            self._ready()
            return
        self._send_str(b"C", f"COPY {n}")
        self._ready()

    def _copy_extended(self, table: str, cols: list[str] | None,
                       fmt: str) -> None:
        """COPY FROM STDIN over the extended protocol (Execute of COPY)."""
        try:
            columns = self.backend.copy_columns(self.state, table, cols)
        except Exception as exc:
            code, message = _pg_error(exc)
            self._error(code, message)
            self._skip_to_sync_and_ready()
            return
        self._send_copy_in_response(len(columns),
                                    1 if fmt == "binary" else 0)
        data, fail_msg = self._read_copy_data()
        if fail_msg is not None:
            self._error("57014", fail_msg or "COPY failed by client")
            self._skip_to_sync_and_ready()
            return
        try:
            n = self._execute_copy_data(table, columns, data, fmt)
        except Exception as exc:
            code, message = _pg_error(exc)
            self._error(code, message)
            if self.state.in_tx:
                self.state.tx_failed = True
            self._skip_to_sync_and_ready()
            return
        self._send_str(b"C", f"COPY {n}")
        # back to the message loop; the client's Sync gets ReadyForQuery

    # -- COPY TO STDOUT ------------------------------------------------------------

    def _copy_to_simple(self, query: str, fmt: str) -> None:
        """COPY (query) TO STDOUT over the simple query protocol.

        DuckDB's postgres extension reads all result data this way, in
        binary format. Runs on the transaction's connection when a
        transaction is open (sees uncommitted writes), else the read path.
        """
        binary = fmt == "binary"
        try:
            results = self.backend.execute_batch(self.state, query)
        except Exception as exc:
            code, message = _pg_error(exc)
            self._error(code, message)
            self._ready()
            return
        res = results[-1] if results else Result()
        oids = _resolve_oids(res.columns, res.rows, res.col_oids)
        fmt_code = 1 if binary else 0
        payload = struct.pack("!Bh", fmt_code, len(res.columns))
        payload += b"".join(struct.pack("!h", fmt_code)
                            for _ in res.columns)
        self._send(b"H", payload)  # CopyOutResponse
        data = (self._encode_binary_copy(res.rows, oids) if binary
                else self._encode_text_copy(res.rows, oids))
        for i in range(0, len(data), 65536):
            self._send(b"d", data[i:i + 65536])  # CopyData
        self._send(b"c")  # CopyDone
        self._send_str(b"C", f"COPY {len(res.rows)}")
        self._ready()

    def _encode_binary_copy(self, rows: list[tuple], oids: list[int]) -> bytes:
        """PostgreSQL binary COPY format: signature, flags, rows, trailer."""
        out = [_COPY_BINARY_SIGNATURE, struct.pack("!II", 0, 0)]
        for row in rows:
            out.append(struct.pack("!h", len(row)))
            for i, value in enumerate(row):
                if value is None:
                    out.append(struct.pack("!i", -1))
                else:
                    oid = oids[i] if i < len(oids) else OID_TEXT
                    data = _encode_binary_value(value, oid)
                    out.append(struct.pack("!i", len(data)) + data)
        out.append(struct.pack("!h", -1))  # trailer
        return b"".join(out)

    @staticmethod
    def _encode_text_copy(rows: list[tuple], oids: list[int]) -> bytes:
        """PostgreSQL text COPY format: tab-separated, \\N nulls, escapes."""
        lines = []
        for row in rows:
            fields = []
            for i, value in enumerate(row):
                if value is None:
                    fields.append("\\N")
                    continue
                oid = oids[i] if i < len(oids) else OID_TEXT
                if isinstance(value, (bytes, bytearray, memoryview)):
                    s = "\\x" + bytes(value).hex()
                elif oid == OID_BOOL:
                    s = "t" if value else "f"  # PG bool text is t/f
                else:
                    s = str(value)
                s = (s.replace("\\", "\\\\").replace("\t", "\\t")
                     .replace("\n", "\\n").replace("\r", "\\r"))
                fields.append(s)
            lines.append("\t".join(fields))
        return (("\n".join(lines) + "\n") if lines else "").encode("utf-8")

    # -- result encoding -----------------------------------------------------------

    def _send_row_description(self, cols: list[str], oids: list[int]) -> None:
        payload = struct.pack("!h", len(cols))
        for name, oid in zip(cols, oids):
            payload += name.encode("utf-8") + b"\x00"
            payload += struct.pack("!IhIhih", 0, 0, oid,
                                   _TYPLEN.get(oid, -1), -1, 0)
        self._send(b"T", payload)

    def _send_data_rows(self, rows: list[tuple], oids: list[int],
                        fmts: list[int] | None = None) -> None:
        """DataRows in the formats the Bind requested (default: all text).

        One format code applies to every column; otherwise codes are
        per-column with text as the default, as in the Bind message.
        """
        fmts = fmts or []
        for row in rows:
            payload = struct.pack("!h", len(row))
            for i, value in enumerate(row):
                if value is None:
                    payload += struct.pack("!i", -1)
                else:
                    oid = oids[i] if i < len(oids) else OID_TEXT
                    fmt = (fmts[0] if len(fmts) == 1
                           else fmts[i] if fmts and i < len(fmts) else 0)
                    if fmt == 1:
                        if oid not in _BINARY_RESULT_OIDS:
                            raise UnsupportedStatement(
                                f"binary result format for type OID {oid} "
                                f"is not supported yet")
                        data = _encode_binary_value(value, oid)
                    else:
                        data = _encode_value(value, oid)
                    payload += struct.pack("!i", len(data)) + data
            self._send(b"D", payload)
