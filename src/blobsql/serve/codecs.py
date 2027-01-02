"""Special-type codecs for the pgwire frontend.

Each special PostgreSQL type gets its own codec, per the typing design:
how a Bind parameter decodes to the Python value bound into SQLite, and
how a SQLite result value encodes back to PostgreSQL text/binary wire
formats. Plain scalar types (int/float/bool/bytea/string) stay inline in
pgwire.py; only types needing real conversion live here, one codec each.

Every codec owns its SQLite storage representation (e.g. uuid -> 16-byte
BLOB, "blob16"); the declared-type table in serve/__init__.py maps the
SQL declared type to the typname, and this module maps the wire OID to
the conversion. Result values may also arrive in a lenient form (e.g. a
uuid written as a SQL string literal stores as TEXT); codecs normalize
those on the way out.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import struct
from dataclasses import dataclass
from typing import Callable

from . import (InvalidBinaryRepresentation, InvalidTextRepresentation,
               UnsupportedStatement)

OID_UUID = 2950
OID_JSON = 114
OID_JSONB = 3802
OID_TIMESTAMP = 1114
OID_TIMESTAMPTZ = 1184


@dataclass(frozen=True)
class Codec:
    """Wire <-> storage conversion for one special type.

    decode_param: (raw bytes, format code) -> Python value bound into
        SQLite. Raises InvalidTextRepresentation (22P02) on bad input.
    encode_text / encode_binary: SQLite result value -> PostgreSQL wire
        bytes in the respective format.
    """

    decode_param: Callable[[bytes, int], object]
    encode_text: Callable[[object], bytes]
    encode_binary: Callable[[object], bytes]


# -- uuid (storage: blob16, 16 raw bytes big-endian) -------------------------------

_UUID_HEX_RE = re.compile(r"^[0-9a-fA-F]{32}$")


def parse_uuid(value) -> bytes:
    """Normalize a uuid to the blob16 storage form.

    Accepts the text shapes PostgreSQL accepts (hyphenated, plain 32-hex,
    {braced}, urn:uuid:-prefixed, any case) and 16 raw bytes. Raises
    InvalidTextRepresentation (22P02) on anything else.
    """
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        if len(raw) != 16:
            raise InvalidTextRepresentation(
                f"invalid binary representation for type uuid: "
                f"{len(raw)} bytes (expected 16)")
        return raw
    s = str(value).strip()
    if s.lower().startswith("urn:uuid:"):
        s = s[9:]
    if s.startswith("{") and s.endswith("}"):
        s = s[1:-1]
    hexpart = s.replace("-", "")
    if not _UUID_HEX_RE.match(hexpart):
        raise InvalidTextRepresentation(
            f'invalid input syntax for type uuid: "{value}"')
    return bytes.fromhex(hexpart)


def format_uuid(raw: bytes) -> str:
    """blob16 -> canonical lowercase hyphenated text form."""
    h = bytes(raw).hex()
    return f"{h[0:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}"


def _uuid_decode_param(raw: bytes, fmt: int):
    if fmt == 0:  # text
        return parse_uuid(raw.decode("utf-8", "replace"))
    return parse_uuid(raw)  # binary: exactly 16 bytes


def _uuid_encode_text(value) -> bytes:
    return format_uuid(parse_uuid(value)).encode("ascii")


def _uuid_encode_binary(value) -> bytes:
    return parse_uuid(value)


UUID_CODEC = Codec(decode_param=_uuid_decode_param,
                   encode_text=_uuid_encode_text,
                   encode_binary=_uuid_encode_binary)

# OID -> codec. pgwire consults this registry before its inline scalar
# handling, on both the parameter and the result path.
SPECIAL_CODECS: dict[int, Codec] = {OID_UUID: UUID_CODEC}


# -- json / jsonb (storage: JSON text as given) --------------------------------
#
# Text wire format is the JSON text itself. jsonb binary format is a
# single version byte (1) followed by the UTF-8 JSON text; json has no
# binary format in PostgreSQL either, so binary json is refused.
# Storage is as-given (validated on the way in): PG normalizes jsonb
# (key order, whitespace, duplicate keys) and we do not - documented
# gap. SQL-literal writes bypass validation (lenient read path).


def parse_json_text(s: str):
    """Validate JSON text; returns the Python value. Raises
    InvalidTextRepresentation (22P02) on invalid JSON."""
    try:
        return json.loads(s)
    except json.JSONDecodeError:
        raise InvalidTextRepresentation(
            f'invalid input syntax for type json: "{s}"') from None


def _json_decode_param(raw: bytes, fmt: int, binary_ok: bool) -> str:
    if fmt == 0:
        text = raw.decode("utf-8", "replace")
        parse_json_text(text)
        return text
    if not binary_ok:
        raise UnsupportedStatement("type json has no binary format")
    if not raw or raw[0] != 1:
        raise InvalidBinaryRepresentation(
            "invalid binary representation for type jsonb: "
            f"version byte {raw[0] if raw else 'missing'} (want 1)")
    text = raw[1:].decode("utf-8", "replace")
    parse_json_text(text)
    return text


def _json_decode_param_text(raw: bytes, fmt: int) -> str:
    return _json_decode_param(raw, fmt, binary_ok=False)


def _jsonb_decode_param(raw: bytes, fmt: int) -> str:
    return _json_decode_param(raw, fmt, binary_ok=True)


def _json_encode_text(value) -> bytes:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    return json.dumps(value, ensure_ascii=False,
                      separators=(",", ":")).encode("utf-8")


def _json_encode_binary_refused(value) -> bytes:
    raise UnsupportedStatement("type json has no binary format")


def _jsonb_encode_binary(value) -> bytes:
    return b"\x01" + _json_encode_text(value)


JSON_CODEC = Codec(decode_param=_json_decode_param_text,
                   encode_text=_json_encode_text,
                   encode_binary=_json_encode_binary_refused)

JSONB_CODEC = Codec(decode_param=_jsonb_decode_param,
                    encode_text=_json_encode_text,
                    encode_binary=_jsonb_encode_binary)

SPECIAL_CODECS[OID_JSON] = JSON_CODEC
SPECIAL_CODECS[OID_JSONB] = JSONB_CODEC


# -- timestamp / timestamptz (storage: int64 µs since Unix epoch, UTC) ------
#
# Creative storage mapping (docs/unity-catalog-pgwire.md architectural
# rule): the storage form is a plain SQLite INTEGER of microseconds
# since 1970-01-01T00:00:00Z, so ordering and range comparisons are
# native numeric comparisons. The wire binary form is PostgreSQL's
# int64 microseconds since 2000-01-01T00:00:00Z (big-endian); the
# codec translates between the two epochs. Text form is PostgreSQL's
# "YYYY-MM-DD HH:MM:SS[.ffffff][+HH[:MM]]".
#
# timestamp (without time zone) values are read and written as UTC -
# PostgreSQL would apply the session TimeZone; blobsql fixes UTC
# (documented simplification). Result values may arrive leniently
# (SQL string literals store as TEXT); the codecs normalize those on
# the way out, like the uuid codec.

_PG_EPOCH_OFFSET_US = 946684800000000  # 2000-01-01T00:00:00Z in Unix µs
_UNIX_EPOCH = dt.datetime(1970, 1, 1)

_TS_RE = re.compile(
    r"^\s*(\d{4}-\d{2}-\d{2})"
    r"(?:[T ](\d{2}:\d{2}(?::\d{2})?(?:\.\d{1,6})?))?"
    r"\s*([+-]\d{2}(?::?\d{2})?(?::?\d{2})?|Z)?\s*$", re.I)


def _norm_tz_offset(offset: str | None) -> str:
    """Normalize a trailing offset to ±HH:MM[:SS] for fromisoformat."""
    if not offset:
        return ""
    if offset.upper() == "Z":
        return "+00:00"
    sign, body = offset[0], offset[1:].replace(":", "")
    if len(body) == 2:
        body += "00"
    if len(body) == 4:
        body = body[:2] + ":" + body[2:]
    elif len(body) == 6:
        body = body[:2] + ":" + body[2:4] + ":" + body[4:]
    return sign + body


def parse_timestamp_us(value) -> int:
    """Normalize a timestamp to the storage form: int64 microseconds
    since the Unix epoch (UTC).

    Accepts int (already storage form), str (PostgreSQL/ISO text with
    optional time and offset; naive values are read as UTC) and 8-byte
    blobs (big-endian storage form). Raises InvalidTextRepresentation
    (22P02) / InvalidBinaryRepresentation (22P03) on anything else.
    """
    if isinstance(value, bool):
        raise InvalidTextRepresentation(
            f"invalid input syntax for type timestamp: {value!r}")
    if isinstance(value, int):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        if len(raw) != 8:
            raise InvalidBinaryRepresentation(
                f"invalid binary representation for type timestamp: "
                f"{len(raw)} bytes (expected 8)")
        return struct.unpack("!q", raw)[0]
    s = str(value).strip()
    m = _TS_RE.match(s)
    if not m:
        raise InvalidTextRepresentation(
            f'invalid input syntax for type timestamp: "{value}"')
    date, time, offset = m.groups()
    iso = f"{date}T{time or '00:00:00'}{_norm_tz_offset(offset)}"
    try:
        parsed = dt.datetime.fromisoformat(iso)
    except ValueError:
        raise InvalidTextRepresentation(
            f'invalid input syntax for type timestamp: "{value}"'
        ) from None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(dt.timezone.utc).replace(tzinfo=None)
    delta = parsed - _UNIX_EPOCH
    return (delta.days * 86400 + delta.seconds) * 1000000 \
        + delta.microseconds


def format_timestamp_us(us: int, with_tz: bool) -> str:
    """Storage form -> PostgreSQL text form (UTC; '+00' suffix for
    timestamptz)."""
    moment = _UNIX_EPOCH + dt.timedelta(microseconds=us)
    text = moment.strftime("%Y-%m-%d %H:%M:%S")
    if moment.microsecond:
        text += f".{moment.microsecond:06d}".rstrip("0")
    return text + ("+00" if with_tz else "")


def _make_timestamp_codec(with_tz: bool) -> Codec:
    typename = "timestamptz" if with_tz else "timestamp"

    def decode_param(raw: bytes, fmt: int) -> int:
        if fmt == 0:  # text
            return parse_timestamp_us(raw.decode("utf-8", "replace"))
        # binary: PostgreSQL int64 µs since 2000-01-01, big-endian.
        # storage is µs since 1970-01-01, so the PG-epoch offset is
        # ADDED on the way in (wire 0 = 2000-01-01 = offset in Unix µs).
        if len(raw) != 8:
            raise InvalidBinaryRepresentation(
                f"invalid binary representation for type {typename}: "
                f"{len(raw)} bytes (expected 8)")
        return struct.unpack("!q", raw)[0] + _PG_EPOCH_OFFSET_US

    def encode_text(value) -> bytes:
        return format_timestamp_us(
            parse_timestamp_us(value), with_tz).encode("ascii")

    def encode_binary(value) -> bytes:
        # storage (Unix µs) -> wire (µs since 2000-01-01): subtract
        return struct.pack(
            "!q", parse_timestamp_us(value) - _PG_EPOCH_OFFSET_US)

    return Codec(decode_param=decode_param, encode_text=encode_text,
                 encode_binary=encode_binary)


TIMESTAMP_CODEC = _make_timestamp_codec(with_tz=False)
TIMESTAMPTZ_CODEC = _make_timestamp_codec(with_tz=True)

SPECIAL_CODECS[OID_TIMESTAMP] = TIMESTAMP_CODEC
SPECIAL_CODECS[OID_TIMESTAMPTZ] = TIMESTAMPTZ_CODEC
