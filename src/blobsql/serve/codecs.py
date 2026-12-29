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

import json
import re
from dataclasses import dataclass
from typing import Callable

from . import (InvalidBinaryRepresentation, InvalidTextRepresentation,
               UnsupportedStatement)

OID_UUID = 2950
OID_JSON = 114
OID_JSONB = 3802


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
