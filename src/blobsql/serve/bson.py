"""BSON codec for the MongoDB wire frontend (phase 0/1 types).

Stdlib-only, owned in-repo like snappy.py. Supported types: double,
string, document, array, binary (subtype 0x00 generic + 0x04 uuid),
ObjectId, bool, UTC datetime, null, regex, int32, int64. Deferred
types (decimal128, JS code, symbol, DBRef, min/max key, internal
timestamp, undefined) raise BsonError loudly - unknown type bytes are
never silently misparsed.

Python mapping: dict <-> document (insertion order preserved), list <-
-> array, bytes <-> binary subtype 0x00, uuid.UUID <-> binary subtype
0x04, ObjectId <-> 0x07, datetime (tz-aware) <-> 0x09, Regex <-> 0x0B,
int -> int32 when it fits else int64. bool is checked before int.

Round-trip validated against pymongo's BSON in dev tests (WSL), the
same oracle pattern as the snappy/cramjam validation.
"""

from __future__ import annotations

import datetime as _dt
import struct
import uuid as _uuid


class BsonError(ValueError):
    """Malformed BSON or an unsupported type byte."""


# -- type bytes ------------------------------------------------------------------

T_DOUBLE = 0x01
T_STRING = 0x02
T_DOCUMENT = 0x03
T_ARRAY = 0x04
T_BINARY = 0x05
T_UNDEFINED = 0x06          # deferred
T_OBJECTID = 0x07
T_BOOL = 0x08
T_DATETIME = 0x09
T_NULL = 0x0A
T_REGEX = 0x0B
T_DBREF = 0x0C              # deferred
T_CODE = 0x0D               # deferred
T_SYMBOL = 0x0E             # deferred
T_CODE_W_SCOPE = 0x0F       # deferred
T_INT32 = 0x10
T_TIMESTAMP = 0x11          # deferred (internal MongoDB timestamp)
T_INT64 = 0x12
T_DECIMAL128 = 0x13         # deferred
T_MIN_KEY = 0xFF            # deferred
T_MAX_KEY = 0x7F            # deferred

_DENIED = {
    T_UNDEFINED: "undefined",
    T_DBREF: "DBRef",
    T_CODE: "javascript code",
    T_SYMBOL: "symbol",
    T_CODE_W_SCOPE: "javascript code with scope",
    T_TIMESTAMP: "internal timestamp",
    T_DECIMAL128: "decimal128",
    T_MIN_KEY: "min key",
    T_MAX_KEY: "max key",
}

BINARY_SUBTYPE_GENERIC = 0x00
BINARY_SUBTYPE_UUID = 0x04
BINARY_SUBTYPE_UUID_LEGACY = 0x03

_EPOCH = _dt.datetime(1970, 1, 1, tzinfo=_dt.timezone.utc)


# -- value wrappers ----------------------------------------------------------------

class ObjectId:
    """12-byte BSON ObjectId (4-byte epoch seconds, 5-byte random,
    3-byte counter). Generation is process-local like the drivers'."""

    _random = None
    _counter = None

    def __init__(self, raw: bytes):
        if len(raw) != 12:
            raise BsonError(f"ObjectId must be 12 bytes, got {len(raw)}")
        self.raw = bytes(raw)

    @classmethod
    def _init_class_state(cls):
        if cls._random is None:
            import os
            cls._random = os.urandom(5)
            cls._counter = int.from_bytes(os.urandom(3), "big")

    @classmethod
    def generate(cls) -> "ObjectId":
        cls._init_class_state()
        cls._counter = (cls._counter + 1) % 0xFFFFFF
        sec = int(_dt.datetime.now(_dt.timezone.utc).timestamp())
        return cls(struct.pack(">I", sec) + cls._random
                   + cls._counter.to_bytes(3, "big"))

    def __eq__(self, other):
        return isinstance(other, ObjectId) and self.raw == other.raw

    def __hash__(self):
        return hash(self.raw)

    def __repr__(self):
        return f"ObjectId('{self.raw.hex()}')"


class Regex:
    """BSON regex: pattern cstring + options cstring."""

    def __init__(self, pattern: str, options: str = ""):
        self.pattern = pattern
        self.options = options

    def __eq__(self, other):
        return (isinstance(other, Regex) and self.pattern == other.pattern
                and self.options == other.options)

    def __repr__(self):
        return f"Regex({self.pattern!r}, {self.options!r})"


# -- encoding ----------------------------------------------------------------------

def _cstring(s: str) -> bytes:
    b = s.encode("utf-8")
    if b"\x00" in b:
        raise BsonError("cstring contains a null byte")
    return b + b"\x00"


def _encode_element(name: str, value) -> bytes:
    out = bytearray()
    if value is None:
        out += bytes([T_NULL]) + _cstring(name)
    elif isinstance(value, bool):
        out += bytes([T_BOOL]) + _cstring(name) + bytes([1 if value else 0])
    elif isinstance(value, int):
        if -(2 ** 31) <= value < 2 ** 31:
            out += bytes([T_INT32]) + _cstring(name) + struct.pack("<i", value)
        elif -(2 ** 63) <= value < 2 ** 63:
            out += bytes([T_INT64]) + _cstring(name) + struct.pack("<q", value)
        else:
            raise BsonError(f"int out of int64 range: {value}")
    elif isinstance(value, float):
        out += bytes([T_DOUBLE]) + _cstring(name) + struct.pack("<d", value)
    elif isinstance(value, str):
        b = value.encode("utf-8")
        out += (bytes([T_STRING]) + _cstring(name)
                + struct.pack("<i", len(b) + 1) + b + b"\x00")
    elif isinstance(value, dict):
        out += bytes([T_DOCUMENT]) + _cstring(name) + encode_document(value)
    elif isinstance(value, (list, tuple)):
        out += bytes([T_ARRAY]) + _cstring(name) + encode_array(value)
    elif isinstance(value, ObjectId):
        out += bytes([T_OBJECTID]) + _cstring(name) + value.raw
    elif isinstance(value, _uuid.UUID):
        out += (bytes([T_BINARY]) + _cstring(name)
                + struct.pack("<i", 16) + bytes([BINARY_SUBTYPE_UUID])
                + value.bytes)
    elif isinstance(value, (bytes, bytearray, memoryview)):
        b = bytes(value)
        out += (bytes([T_BINARY]) + _cstring(name)
                + struct.pack("<i", len(b)) + bytes([BINARY_SUBTYPE_GENERIC])
                + b)
    elif isinstance(value, _dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=_dt.timezone.utc)
        ms = int((value - _EPOCH).total_seconds() * 1000)
        out += bytes([T_DATETIME]) + _cstring(name) + struct.pack("<q", ms)
    elif isinstance(value, Regex):
        out += (bytes([T_REGEX]) + _cstring(name)
                + _cstring(value.pattern) + _cstring(value.options))
    else:
        raise BsonError(f"cannot BSON-encode {type(value).__name__}")
    return bytes(out)


def encode_document(doc: dict) -> bytes:
    """dict -> BSON document bytes (int32 length + elements + \\x00)."""
    body = b"".join(_encode_element(str(k), v) for k, v in doc.items())
    return struct.pack("<i", len(body) + 5) + body + b"\x00"


def encode_array(values) -> bytes:
    """list -> BSON array bytes (document with "0", "1", ... keys)."""
    doc = {str(i): v for i, v in enumerate(values)}
    return encode_document(doc)


# -- decoding ----------------------------------------------------------------------

def _read_cstring(data: bytes, pos: int) -> tuple[str, int]:
    try:
        end = data.index(b"\x00", pos)
    except ValueError:
        raise BsonError("unterminated cstring") from None
    return data[pos:end].decode("utf-8"), end + 1


def _decode_value(type_byte: int, data: bytes, pos: int):
    """Decode one value at pos; returns (value, new_pos)."""
    if type_byte in _DENIED:
        raise BsonError(
            f"unsupported BSON type {_DENIED[type_byte]!r} "
            f"(0x{type_byte:02x})")
    if type_byte == T_DOUBLE:
        return struct.unpack_from("<d", data, pos)[0], pos + 8
    if type_byte == T_STRING:
        (ln,) = struct.unpack_from("<i", data, pos)
        pos += 4
        s = data[pos:pos + ln - 1].decode("utf-8")
        return s, pos + ln
    if type_byte in (T_DOCUMENT, T_ARRAY):
        (ln,) = struct.unpack_from("<i", data, pos)
        doc, _ = decode_document(data[pos:pos + ln])
        if type_byte == T_ARRAY:
            return [doc[str(i)] for i in range(len(doc))], pos + ln
        return doc, pos + ln
    if type_byte == T_BINARY:
        (ln,) = struct.unpack_from("<i", data, pos)
        subtype = data[pos + 4]
        raw = data[pos + 5:pos + 5 + ln]
        if subtype == BINARY_SUBTYPE_GENERIC:
            return bytes(raw), pos + 5 + ln
        if subtype in (BINARY_SUBTYPE_UUID, BINARY_SUBTYPE_UUID_LEGACY):
            if ln != 16:
                raise BsonError(f"uuid binary has {ln} bytes, want 16")
            return _uuid.UUID(bytes=bytes(raw)), pos + 5 + ln
        raise BsonError(f"unsupported binary subtype 0x{subtype:02x}")
    if type_byte == T_OBJECTID:
        return ObjectId(data[pos:pos + 12]), pos + 12
    if type_byte == T_BOOL:
        return data[pos] != 0, pos + 1
    if type_byte == T_DATETIME:
        (ms,) = struct.unpack_from("<q", data, pos)
        return _EPOCH + _dt.timedelta(milliseconds=ms), pos + 8
    if type_byte == T_NULL:
        return None, pos
    if type_byte == T_REGEX:
        pattern, pos = _read_cstring(data, pos)
        options, pos = _read_cstring(data, pos)
        return Regex(pattern, options), pos
    if type_byte == T_INT32:
        return struct.unpack_from("<i", data, pos)[0], pos + 4
    if type_byte == T_INT64:
        return struct.unpack_from("<q", data, pos)[0], pos + 8
    raise BsonError(f"unknown BSON type byte 0x{type_byte:02x}")


def decode_document(data: bytes) -> tuple[dict, int]:
    """BSON document bytes -> (dict, bytes consumed). Raises BsonError
    on malformed input (truncation, bad lengths, unknown types)."""
    try:
        return _decode_document_inner(data)
    except (struct.error, IndexError, UnicodeDecodeError) as e:
        raise BsonError(f"malformed BSON: {e}") from None


def _decode_document_inner(data: bytes) -> tuple[dict, int]:
    if len(data) < 5:
        raise BsonError("document shorter than 5 bytes")
    (total,) = struct.unpack_from("<i", data, 0)
    if total < 5 or total > len(data):
        raise BsonError(f"bad document length {total} (have {len(data)})")
    if data[total - 1] != 0:
        raise BsonError("document not null-terminated")
    doc: dict = {}
    pos = 4
    while pos < total - 1:
        type_byte = data[pos]
        pos += 1
        name, pos = _read_cstring(data, pos)
        value, pos = _decode_value(type_byte, data, pos)
        doc[name] = value
    if pos != total - 1:
        raise BsonError("element overruns document boundary")
    return doc, total
