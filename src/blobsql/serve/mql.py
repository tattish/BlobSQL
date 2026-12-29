"""MQL -> SQL translation and Extended JSON storage for the MongoDB frontend.

Storage model (shared-namespace decision): a collection is a SQLite table
``(_id BLOB PRIMARY KEY, doc TEXT)``; ``doc`` holds the document as
*relaxed* Extended JSON v2 - ObjectId -> ``{"$oid": hex}``, UTC datetime
-> ``{"$date": ISO-ms}``, binary -> ``{"$binary": {base64, subType}}``,
regex -> ``{"$regularExpression": {pattern, options}}``; numbers,
strings, bools and null stay native JSON, so ``json_extract`` comparisons
work directly. The ``_id`` column stores ObjectIds as their 12 raw bytes
and any other _id type as its Extended JSON text - the same encoding
``id_column_value`` uses on the query side, so equality lookups match.

Known gaps (documented in docs/mongodb-wire.md): a stored single-key
``{"$oid": ...}``-shaped user document is read back as an ObjectId (the
same ambiguity real drivers have with Extended JSON); bool and int
compare equal (SQLite JSON extracts true/false as 1/0); cross-BSON-type
comparison ordering (type bracketing) is best-effort.

Unsupported shapes raise MqlError, which the frontend maps to a clean
BadValue (2) error - never silent wrong results.
"""

from __future__ import annotations

import base64
import datetime as dt
import json
import re
import uuid

from .bson import ObjectId, Regex

_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
_SAFE_SEGMENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class MqlError(ValueError):
    """Unsupported or malformed MQL; maps to BadValue (2)."""


# -- Extended JSON storage codec ----------------------------------------------------

def _iso(value: dt.datetime) -> str:
    """datetime -> the exact ISO-ms form _parse_date accepts back."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.timezone.utc)
    value = value.astimezone(dt.timezone.utc)
    return (value.strftime("%Y-%m-%dT%H:%M:%S.")
            + f"{value.microsecond // 1000:03d}Z")


def _parse_date(v) -> dt.datetime:
    if isinstance(v, str):
        d = dt.datetime.fromisoformat(v.replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return _EPOCH + dt.timedelta(milliseconds=v)
    if isinstance(v, dict) and "$numberLong" in v:
        return _EPOCH + dt.timedelta(milliseconds=int(v["$numberLong"]))
    raise MqlError(f"cannot parse $date value {v!r}")


def to_extjson(value):
    """BSON value -> JSON-able Python object (relaxed Extended JSON v2)."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, ObjectId):
        return {"$oid": value.raw.hex()}
    if isinstance(value, dt.datetime):
        return {"$date": _iso(value)}
    if isinstance(value, uuid.UUID):
        return {"$binary": {"base64": base64.b64encode(value.bytes).decode(),
                            "subType": "04"}}
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"$binary": {"base64": base64.b64encode(bytes(value)).decode(),
                            "subType": "00"}}
    if isinstance(value, Regex):
        return {"$regularExpression": {"pattern": value.pattern,
                                       "options": value.options}}
    if isinstance(value, dict):
        return {str(k): to_extjson(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_extjson(v) for v in value]
    raise MqlError(f"cannot store value of type {type(value).__name__}")


def from_extjson(value):
    """JSON-able Python object -> BSON value (inverse of to_extjson)."""
    if isinstance(value, dict):
        if set(value) == {"$oid"} and isinstance(value["$oid"], str):
            return ObjectId(bytes.fromhex(value["$oid"]))
        if set(value) == {"$date"}:
            return _parse_date(value["$date"])
        if set(value) == {"$binary"}:
            b = value["$binary"]
            raw = base64.b64decode(b["base64"])
            if b.get("subType") == "04":
                return uuid.UUID(bytes=raw)
            return raw
        if set(value) == {"$regularExpression"}:
            r = value["$regularExpression"]
            return Regex(r.get("pattern", ""), r.get("options", ""))
        return {k: from_extjson(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_extjson(v) for v in value]
    return value


def dumps_value(value) -> str:
    """One BSON value -> its Extended JSON text (for json() wrapping)."""
    return json.dumps(to_extjson(value), ensure_ascii=False,
                      separators=(",", ":"))


def dumps_document(doc: dict) -> str:
    return dumps_value(doc)


def loads_document(text: str) -> dict:
    return from_extjson(json.loads(text))


def id_column_value(value) -> bytes:
    """_id value -> the _id column encoding (ObjectId -> 12 raw bytes,
    anything else -> its Extended JSON text)."""
    if isinstance(value, ObjectId):
        return value.raw
    if value is None:
        raise MqlError("_id cannot be null")
    if isinstance(value, (dict, list)):
        raise MqlError("_id cannot be a document or array")
    return dumps_value(value).encode("utf-8")


# -- path and SQL literal helpers -----------------------------------------------------

def _json_path(key: str) -> str:
    """MQL field path -> SQLite JSON path: "a.b" -> $.a.b, "a.0" -> $.a[0]."""
    if not key:
        raise MqlError("empty field path")
    out = "$"
    for seg in key.split("."):
        if seg.isdigit():
            out += f"[{int(seg)}]"
        elif _SAFE_SEGMENT.match(seg):
            out += "." + seg
        elif '"' in seg or "'" in seg:
            raise MqlError(f"field path segment {seg!r} needs quoting we "
                           f"do not support")
        else:
            out += '."' + seg + '"'
    return out


def _path_sql(key: str) -> str:
    """The JSON path as a quoted SQL string literal."""
    return "'" + _json_path(key).replace("'", "''") + "'"


# -- filter translation ------------------------------------------------------------------

_OPS = {"$gt": ">", "$gte": ">=", "$lt": "<", "$lte": "<=", "$ne": "!="}


def _comparison(key: str, value) -> tuple[str, str]:
    """(SQL expression, param) comparing field ``key`` to a scalar BSON
    value. Wrapper-typed values compare through their Extended JSON
    sub-path (ObjectId via $oid, datetime via $date, binary via
    $binary.base64)."""
    path = _path_sql(key)
    if isinstance(value, ObjectId):
        return f"json_extract(doc, {path} || '.$oid')", value.raw.hex()
    if isinstance(value, dt.datetime):
        return f"json_extract(doc, {path} || '.$date')", _iso(value)
    if isinstance(value, uuid.UUID):
        return (f"json_extract(doc, {path} || '.$binary.base64')",
                base64.b64encode(value.bytes).decode())
    if isinstance(value, (bytes, bytearray, memoryview)):
        return (f"json_extract(doc, {path} || '.$binary.base64')",
                base64.b64encode(bytes(value)).decode())
    if isinstance(value, Regex):
        raise MqlError("$regex is not implemented yet (phase 2)")
    if isinstance(value, bool):
        # SQLite JSON extracts true/false as 1/0 (bool==int gap, documented)
        return f"json_extract(doc, {path})", 1 if value else 0
    if value is None or isinstance(value, (dict, list)):
        raise MqlError(f"cannot compare field {key!r} to "
                       f"{type(value).__name__}")
    return f"json_extract(doc, {path})", value


def _translate_id(value) -> tuple[str, list]:
    """Filter on the _id column (ObjectId blob / extJSON text encoding)."""
    if isinstance(value, dict) and value and all(
            k.startswith("$") for k in value):
        sqls, params = [], []
        for op, arg in value.items():
            if op in _OPS:
                if arg is None or isinstance(arg, (dict, list)):
                    raise MqlError(f"_id {op} needs a scalar operand")
                sqls.append(f"_id {_OPS[op]} ?")
                params.append(id_column_value(arg))
            elif op == "$in":
                if not isinstance(arg, list):
                    raise MqlError("$in requires an array")
                if not arg:
                    sqls.append("1=0")
                    continue
                sqls.append("(" + " OR ".join("_id = ?" for _ in arg) + ")")
                params.extend(id_column_value(v) for v in arg)
            elif op == "$exists":
                sqls.append("1=1" if arg else "1=0")  # PK is never absent
            else:
                raise MqlError(f"operator {op} is not implemented yet "
                               f"(phase 2)")
        return " AND ".join(sqls), params
    return "_id = ?", [id_column_value(value)]


def _translate_operators(key: str, ops: dict) -> tuple[str, list]:
    sqls, params = [], []
    for op, arg in ops.items():
        if op in _OPS:
            if op == "$ne":
                expr, param = _comparison(key, arg)
                # $ne also matches documents missing the field (NULL expr)
                sqls.append(f"({expr} IS NULL OR {expr} != ?)")
                params.append(param)
            else:
                expr, param = _comparison(key, arg)
                sqls.append(f"{expr} {_OPS[op]} ?")
                params.append(param)
        elif op == "$in":
            if not isinstance(arg, list):
                raise MqlError("$in requires an array")
            if not arg:
                sqls.append("1=0")
                continue
            ors = []
            for v in arg:
                if v is None:
                    ors.append(f"json_extract(doc, {_path_sql(key)}) IS NULL")
                    continue
                expr, param = _comparison(key, v)
                ors.append(f"{expr} = ?")
                params.append(param)
            sqls.append("(" + " OR ".join(ors) + ")")
        elif op == "$exists":
            sqls.append(f"json_type(doc, {_path_sql(key)}) IS "
                        f"{'NOT ' if arg else ''}NULL")
        else:
            raise MqlError(f"operator {op} is not implemented yet (phase 2)")
    return " AND ".join(sqls), params


def _translate_field(key: str, value) -> tuple[str, list]:
    if key == "_id":
        return _translate_id(value)
    if key.startswith("_id."):
        raise MqlError("dotted _id paths are not implemented yet")
    if isinstance(value, dict):
        if value and all(k.startswith("$") for k in value):
            return _translate_operators(key, value)
        raise MqlError("subdocument equality is not implemented yet "
                       "(phase 2)")
    if isinstance(value, (list, tuple)):
        raise MqlError("array equality is not implemented yet (phase 2)")
    if value is None:
        # {a: null} matches null and missing (MongoDB semantics)
        return f"json_extract(doc, {_path_sql(key)}) IS NULL", []
    expr, param = _comparison(key, value)
    return f"{expr} = ?", [param]


def _translate_expr(flt: dict) -> tuple[str, list]:
    parts, params = [], []
    for key, value in flt.items():
        if key in ("$and", "$or", "$nor"):
            if not isinstance(value, list) or not value:
                raise MqlError(f"{key} requires a non-empty array")
            subs = [_translate_expr(s) for s in value]
            joiner = " AND " if key == "$and" else " OR "
            sql = "(" + joiner.join(s[0] for s in subs) + ")"
            if key == "$nor":
                sql = f"NOT {sql}"
            parts.append(sql)
            params.extend(p for s in subs for p in s[1])
        elif key.startswith("$"):
            raise MqlError(f"unsupported top-level operator {key}")
        else:
            sql, ps = _translate_field(key, value)
            parts.append(sql)
            params.extend(ps)
    return (" AND ".join(parts) if parts else "1=1"), params


def translate_filter(flt) -> tuple[str, list]:
    """MQL filter document -> (WHERE clause SQL, params). Empty filter
    translates to 1=1. Raises MqlError on unsupported shapes."""
    if flt is None:
        return "1=1", []
    if not isinstance(flt, dict):
        raise MqlError("filter must be a document")
    return _translate_expr(flt)


# -- sort / projection / update ------------------------------------------------------------

def translate_sort(sort) -> str:
    """MQL sort document -> ORDER BY clause (without the keyword)."""
    if not sort:
        return ""
    if not isinstance(sort, dict):
        raise MqlError("sort must be a document")
    parts = []
    for key, direction in sort.items():
        if direction in (1, 1.0, True):
            d = "ASC"
        elif direction in (-1, -1.0, False):
            d = "DESC"
        else:
            raise MqlError(f"bad sort direction {direction!r} for {key!r}")
        if key == "_id":
            expr = "_id"
        elif key.startswith("_id."):
            raise MqlError("dotted _id sort paths are not implemented yet")
        else:
            expr = f"json_extract(doc, {_path_sql(key)})"
        parts.append(f"{expr} {d}")
    return ", ".join(parts)


def apply_projection(doc: dict, projection) -> dict:
    """Top-level inclusion/exclusion projection on a decoded document.
    Dotted paths are phase 2."""
    if not projection:
        return doc
    if not isinstance(projection, dict):
        raise MqlError("projection must be a document")
    if any("." in k for k in projection):
        raise MqlError("dotted projection paths are not implemented yet "
                       "(phase 2)")
    non_id = {k: v for k, v in projection.items() if k != "_id"}
    if (any(bool(v) for v in non_id.values())
            and any(not bool(v) for v in non_id.values())):
        raise MqlError("cannot mix inclusion and exclusion in projection")
    inclusion = any(bool(v) for v in projection.values())
    if inclusion:
        keep = {k for k, v in projection.items() if bool(v)}
        if projection.get("_id", 1):
            keep.add("_id")
        return {k: v for k, v in doc.items() if k in keep}
    drop = {k for k, v in projection.items() if not bool(v)}
    return {k: v for k, v in doc.items() if k not in drop}


def translate_update(u: dict) -> tuple[str, list] | None:
    """Update document -> (SQL expression computing the new doc from the
    old ``doc`` column, params), or None for replacement-style updates
    (no $-operators; the caller re-injects the existing _id).

    $set -> json_set(doc, path, json(?)) chains, $unset -> json_remove.
    Other operators are phase 2 and raise MqlError."""
    if not isinstance(u, dict):
        raise MqlError("update document must be an object")
    if not any(k.startswith("$") for k in u):
        return None  # replacement style
    expr, params = "doc", []
    sets = u.get("$set")
    if sets is not None:
        if not isinstance(sets, dict):
            raise MqlError("$set requires an object")
        for k, v in sets.items():
            if k == "_id" or k.startswith("_id."):
                raise MqlError("cannot modify _id")
            expr = f"json_set({expr}, {_path_sql(k)}, json(?))"
            params.append(dumps_value(v))
    unsets = u.get("$unset")
    if unsets is not None:
        if not isinstance(unsets, dict):
            raise MqlError("$unset requires an object")
        for k in unsets:
            if k == "_id" or k.startswith("_id."):
                raise MqlError("cannot modify _id")
        paths = ", ".join(_path_sql(k) for k in unsets)
        expr = f"json_remove({expr}, {paths})"
    for k in u:
        if k.startswith("$") and k not in ("$set", "$unset"):
            raise MqlError(f"update operator {k} is not implemented yet "
                           f"(phase 2)")
    return expr, params


def replacement_document(u: dict) -> str:
    """Replacement-style update -> the new doc text without _id (the
    caller's SQL re-injects the existing _id from the old doc)."""
    return dumps_document({k: v for k, v in u.items() if k != "_id"})
