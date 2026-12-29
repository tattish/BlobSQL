"""PostgreSQL array codecs for the pgwire frontend (text format, phase 1).

Storage: an array column is a SQLite TEXT column holding JSON (e.g.
``[1,2,3]``, ``["a","b"]``, nested lists for multidimensional arrays).
JSON is the internal lingua franca because SQLite's JSON functions
operate on it; this module converts JSON <-> PostgreSQL array literals
at the wire edges, one codec per array type OID, registered into
codecs.SPECIAL_CODECS by pgwire.py (which imports both modules - the
update lives there to avoid a codecs<->arrays import cycle).

Element storage forms inside the JSON array: numbers stay JSON numbers,
bools stay JSON bools, text stays JSON strings, uuid is the canonical
hyphenated string, bytea is the "\\x"-prefixed hex string, NULL is JSON
null.

Lenient read path (uuid-codec precedent): values written as SQL string
literals store as the raw PostgreSQL literal (``'{1,2}'``), not JSON;
format_array_literal accepts both JSON text and PG literal text and
always emits the canonical literal. Binary array format (params,
results, COPY) is phase 2 and refused with 0A000 here.
"""

from __future__ import annotations

import json
import math

from . import InvalidTextRepresentation, UnsupportedStatement
from .codecs import Codec, format_uuid, parse_uuid

# -- element types ------------------------------------------------------

OID_BOOL = 16
OID_BYTEA = 17
OID_INT8 = 20
OID_INT2 = 21
OID_INT4 = 23
OID_TEXT = 25
OID_FLOAT4 = 700
OID_FLOAT8 = 701
OID_VARCHAR = 1043
OID_UUID = 2950

# array OID -> element OID (PostgreSQL conventions)
ARRAY_OID_TO_ELEM: dict[int, int] = {
    1000: OID_BOOL,    # bool[]
    1001: OID_BYTEA,   # bytea[]
    1005: OID_INT2,    # int2[]
    1007: OID_INT4,    # int4[]
    1016: OID_INT8,    # int8[]
    1009: OID_TEXT,    # text[]
    1015: OID_VARCHAR,  # varchar[]
    1021: OID_FLOAT4,  # float4[]
    1022: OID_FLOAT8,  # float8[]
    2951: OID_UUID,    # uuid[]
}

_ELEM_TYPENAME = {
    OID_BOOL: "boolean", OID_BYTEA: "bytea", OID_INT2: "smallint",
    OID_INT4: "integer", OID_INT8: "bigint", OID_TEXT: "text",
    OID_FLOAT4: "real", OID_FLOAT8: "double precision",
    OID_VARCHAR: "character varying", OID_UUID: "uuid",
}

_INT_RANGES = {OID_INT2: (-(1 << 15), (1 << 15) - 1),
               OID_INT4: (-(1 << 31), (1 << 31) - 1)}


def _elem_error(s: str, elem_oid: int) -> InvalidTextRepresentation:
    return InvalidTextRepresentation(
        f'invalid input syntax for type {_ELEM_TYPENAME[elem_oid]}: "{s}"')


def _elem_to_json(s: str, elem_oid: int):
    """One literal element string -> JSON-storable Python value."""
    if elem_oid == OID_BOOL:
        low = s.lower()
        if low in ("t", "true", "1", "on", "yes"):
            return True
        if low in ("f", "false", "0", "off", "no"):
            return False
        raise _elem_error(s, elem_oid)
    if elem_oid in (OID_INT2, OID_INT4, OID_INT8):
        try:
            v = int(s.strip())
        except ValueError:
            raise _elem_error(s, elem_oid) from None
        if elem_oid in _INT_RANGES:
            lo, hi = _INT_RANGES[elem_oid]
            if not lo <= v <= hi:
                raise _elem_error(s, elem_oid)
        return v
    if elem_oid in (OID_FLOAT4, OID_FLOAT8):
        try:
            v = float(s.strip())
        except ValueError:
            raise _elem_error(s, elem_oid) from None
        if not math.isfinite(v):
            # JSON cannot represent NaN/Infinity; refuse loudly (phase 1)
            raise _elem_error(s, elem_oid)
        return v
    if elem_oid == OID_UUID:
        return format_uuid(parse_uuid(s))
    if elem_oid == OID_BYTEA:
        if s.startswith("\\x"):
            hexpart = s[2:]
            try:
                bytes.fromhex(hexpart)
            except ValueError:
                raise _elem_error(s, elem_oid) from None
            return "\\x" + hexpart.lower()
        return "\\x" + s.encode("utf-8").hex()
    return s  # text / varchar


def _elem_to_literal(v, elem_oid: int) -> str:
    """One JSON-stored Python value -> literal element text (unquoted)."""
    if elem_oid == OID_BOOL:
        if isinstance(v, bool):
            return "t" if v else "f"
        return "t" if _elem_to_json(str(v), elem_oid) else "f"
    if elem_oid in (OID_INT2, OID_INT4, OID_INT8):
        if isinstance(v, float) and not v.is_integer():
            raise _elem_error(str(v), elem_oid)
        return str(int(v))
    if elem_oid in (OID_FLOAT4, OID_FLOAT8):
        return repr(float(v))
    if elem_oid == OID_UUID:
        return format_uuid(parse_uuid(str(v)))
    if elem_oid == OID_BYTEA:
        s = str(v)
        if s.startswith("\\x"):
            return "\\x" + s[2:].lower()
        return "\\x" + s.encode("utf-8").hex()
    return str(v)


# -- literal parser ------------------------------------------------------

_WS = " \t\n\r"


def _skip_ws(text: str, i: int) -> int:
    while i < len(text) and text[i] in _WS:
        i += 1
    return i


def _malformed(full: str) -> InvalidTextRepresentation:
    return InvalidTextRepresentation(f'malformed array literal: "{full}"')


def _parse_value(text: str, i: int, elem_oid: int, full: str):
    """Parse one value (nested array or element) at i; return (value, i)."""
    i = _skip_ws(text, i)
    if i >= len(text):
        raise _malformed(full)
    ch = text[i]
    if ch == "{":
        i += 1
        items = []
        i = _skip_ws(text, i)
        if i < len(text) and text[i] == "}":
            return items, i + 1  # empty array
        while True:
            item, i = _parse_value(text, i, elem_oid, full)
            items.append(item)
            i = _skip_ws(text, i)
            if i < len(text) and text[i] == ",":
                i += 1
                continue
            if i < len(text) and text[i] == "}":
                return items, i + 1
            raise _malformed(full)
    if ch == '"':
        i += 1
        buf: list[str] = []
        while True:
            if i >= len(text):
                raise _malformed(full)  # unterminated quoted element
            c = text[i]
            if c == "\\":
                if i + 1 >= len(text):
                    raise _malformed(full)
                buf.append(text[i + 1])
                i += 2
            elif c == '"':
                i += 1
                break
            else:
                buf.append(c)
                i += 1
        return _elem_to_json("".join(buf), elem_oid), i
    # unquoted element: runs until a separator or whitespace
    j = i
    while j < len(text) and text[j] not in ",}" + _WS:
        j += 1
    s = text[i:j]
    if not s:
        raise _malformed(full)
    if s.upper() == "NULL":
        return None, j
    return _elem_to_json(s, elem_oid), j


def parse_array_literal(text: str, elem_oid: int) -> list:
    """Parse a PostgreSQL array literal into nested Python lists.

    Accepts the optional explicit-bounds prefix (``[0:2]={1,2,3}``);
    bounds are validated for shape but ignored (we always report lower
    bound 1). Raises InvalidTextRepresentation (22P02) on bad input.
    """
    i = _skip_ws(text, 0)
    had_bounds = False
    while i < len(text) and text[i] == "[":
        j = text.find("]", i)
        if j < 0:
            raise _malformed(text)
        had_bounds = True
        i = _skip_ws(text, j + 1)
    if had_bounds and i < len(text) and text[i] == "=":
        i = _skip_ws(text, i + 1)
    value, i = _parse_value(text, i, elem_oid, text)
    i = _skip_ws(text, i)
    if i != len(text):
        raise _malformed(text)
    if not isinstance(value, list):
        raise _malformed(text)
    return value


# -- literal encoder ------------------------------------------------------


def _needs_quotes(s: str) -> bool:
    if not s or s.upper() == "NULL" or s != s.strip():
        return True
    return any(c in s for c in '{}",\\') or any(c in _WS for c in s)


def _encode_value(v, elem_oid: int) -> str:
    if isinstance(v, list):
        return "{" + ",".join(_encode_value(x, elem_oid) for x in v) + "}"
    if v is None:
        return "NULL"
    s = _elem_to_literal(v, elem_oid)
    if _needs_quotes(s):
        return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return s


def _normalize(value, elem_oid: int) -> list:
    """Stored value (JSON text or lenient PG literal) -> nested lists."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        value = bytes(value).decode("utf-8", "replace")
    s = str(value).strip()
    if s.startswith("{"):
        # PG array literal (JSON arrays always start with '['; a leading
        # '{' is unambiguous - this also keeps '{}' = empty array from
        # being misread as a JSON object)
        return parse_array_literal(s, elem_oid)
    try:
        v = json.loads(s)
    except json.JSONDecodeError:
        # lenient: not JSON - parse as a literal to produce the proper
        # error (or accept bounds-prefixed literals starting with '[')
        return parse_array_literal(s, elem_oid)
    if isinstance(v, list):
        return v
    raise InvalidTextRepresentation(
        f"cannot convert JSON {type(v).__name__} to an array")


def format_array_literal(value, elem_oid: int) -> str:
    """Stored value -> canonical PostgreSQL array literal text."""
    return _encode_value(_normalize(value, elem_oid), elem_oid)


def array_to_json(text: str, elem_oid: int) -> str:
    """PG array literal text -> JSON storage text (for Bind params)."""
    return json.dumps(parse_array_literal(text, elem_oid),
                      ensure_ascii=False, separators=(",", ":"))


# -- codec registry ------------------------------------------------------


def _make_array_codec(array_oid: int, elem_oid: int) -> Codec:
    def decode_param(raw: bytes, fmt: int):
        if fmt != 0:
            raise UnsupportedStatement(
                f"binary array parameters are not supported yet "
                f"(type OID {array_oid}); use text format")
        return array_to_json(raw.decode("utf-8", "replace"), elem_oid)

    def encode_text(value) -> bytes:
        return format_array_literal(value, elem_oid).encode("utf-8")

    def encode_binary(value) -> bytes:
        raise UnsupportedStatement(
            f"binary array results are not supported yet "
            f"(type OID {array_oid})")

    return Codec(decode_param=decode_param, encode_text=encode_text,
                 encode_binary=encode_binary)


ARRAY_CODECS: dict[int, Codec] = {
    array_oid: _make_array_codec(array_oid, elem_oid)
    for array_oid, elem_oid in ARRAY_OID_TO_ELEM.items()
}
