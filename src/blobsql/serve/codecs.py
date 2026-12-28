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

import re
from dataclasses import dataclass
from typing import Callable

from . import InvalidTextRepresentation

OID_UUID = 2950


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
