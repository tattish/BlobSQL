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

Query translation (phases 1-2): equality (null matches null+missing),
$gt/$gte/$lt/$lte/$ne/$in/$exists, $and/$or/$nor, $regex (via the
registered ``regexp`` function, options as inline flags), $elemMatch/
$all/$size (via json_each), dot notation, exact subdocument/array
equality (order-sensitive text compare), _id column comparisons, and
wrapper sub-path comparison for ObjectId/datetime/binary values.

Updates run as fetch-transform-update inside the command's write session
(``apply_update``): one lease + one manifest CAS per command, so the
read-modify-write is safe. Operators: $set/$unset/$inc/$push/$pull/
$addToSet (with $each), replacement style, multi and upsert handled by
the caller.

Known gaps (documented in docs/mongodb-wire.md): a stored single-key
``{"$oid": ...}``-shaped user document is read back as an ObjectId (the
same ambiguity real drivers have with Extended JSON); bool and int
compare equal (SQLite JSON extracts true/false as 1/0); cross-BSON-type
comparison ordering (type bracketing) is best-effort; exact
subdocument/array equality compares JSON text, so documents written
outside this frontend with different formatting may not match;
``$regex`` uses Python ``re`` (close to PCRE for common patterns).

Unsupported shapes raise MqlError, which the frontend maps to a clean
BadValue (2) error - never silent wrong results.
"""

from __future__ import annotations

import base64
import copy
import datetime as dt
import json
import re
import uuid

from .bson import ObjectId, Regex

_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
_SAFE_SEGMENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_MISSING = object()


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


# -- path helpers ----------------------------------------------------------------------

def _json_path(key: str) -> str:
    """MQL field path -> SQLite JSON path: "a.b" -> $.a.b, "a.0" -> $.a[0],
    "" -> $ (the document/element itself)."""
    if key == "":
        return "$"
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


def key_from_path(path: str) -> str:
    """SQLite JSON path -> MQL field path, inverse of _json_path:
    '$.a.b[0].\"c d\"' -> 'a.b.0.c d'. Raises MqlError on shapes
    _json_path never produces."""
    if not path.startswith("$"):
        raise MqlError(f"not a document JSON path: {path!r}")
    out = []
    i = 1
    while i < len(path):
        if path[i] == ".":
            if i + 1 < len(path) and path[i + 1] == '"':
                j = path.index('"', i + 2)
                out.append(path[i + 2:j])
                i = j + 1
            else:
                j = i + 1
                while j < len(path) and path[j] not in ".[":
                    j += 1
                out.append(path[i + 1:j])
                i = j
        elif path[i] == "[":
            j = path.index("]", i)
            out.append(path[i + 1:j])
            i = j + 1
        else:
            raise MqlError(f"cannot parse JSON path: {path!r}")
    return ".".join(out)


def _path_parts(key: str) -> list:
    """MQL field path -> [str|int] segments for Python-side walking."""
    return [int(s) if s.isdigit() else s for s in key.split(".")]


def _get_path(doc, parts):
    """Walk a decoded document; returns _MISSING when absent."""
    cur = doc
    for p in parts:
        if isinstance(cur, dict) and isinstance(p, str):
            if p not in cur:
                return _MISSING
            cur = cur[p]
        elif isinstance(cur, list) and isinstance(p, int):
            if p >= len(cur):
                return _MISSING
            cur = cur[p]
        else:
            return _MISSING
    return cur


def _set_path(doc, parts, value, create: bool) -> None:
    """Set a path in a decoded document, creating intermediate
    containers when create is true (lists pad with null like MongoDB)."""
    cur = doc
    for i, p in enumerate(parts[:-1]):
        nxt = parts[i + 1]
        if isinstance(cur, dict) and isinstance(p, str):
            if p not in cur:
                if not create:
                    raise MqlError(f"cannot set missing path {p!r}")
                cur[p] = [] if isinstance(nxt, int) else {}
            cur = cur[p]
        elif isinstance(cur, list) and isinstance(p, int):
            while len(cur) <= p:
                if not create:
                    raise MqlError(f"array index {p} out of range")
                cur.append(None)
            if cur[p] is None and create:
                cur[p] = [] if isinstance(nxt, int) else {}
            cur = cur[p]
        else:
            raise MqlError(f"cannot traverse path segment {p!r}")
    last = parts[-1]
    if isinstance(cur, dict) and isinstance(last, str):
        cur[last] = value
    elif isinstance(cur, list) and isinstance(last, int):
        while len(cur) <= last:
            cur.append(None)
        cur[last] = value
    else:
        raise MqlError(f"cannot set path segment {last!r}")


def _remove_path(doc, parts) -> None:
    """Remove a path; array elements become null ($unset semantics)."""
    parent = _get_path(doc, parts[:-1]) if len(parts) > 1 else doc
    if parent is _MISSING:
        return
    last = parts[-1]
    if isinstance(parent, dict) and isinstance(last, str):
        parent.pop(last, None)
    elif isinstance(parent, list) and isinstance(last, int):
        if last < len(parent):
            parent[last] = None


# -- filter translation ------------------------------------------------------------------

_OPS = {"$gt": ">", "$gte": ">=", "$lt": "<", "$lte": "<=", "$ne": "!="}
_REGEX_FLAG_MAP = {"i": "i", "m": "m", "s": "s", "x": "x", "u": ""}


def _regex_flags(options: str) -> str:
    """MongoDB regex options -> Python inline flag prefix."""
    out = ""
    for ch in options:
        if ch == "l":
            raise MqlError("regex option 'l' (locale) is not supported")
        if ch not in _REGEX_FLAG_MAP:
            raise MqlError(f"unknown regex option {ch!r}")
        out += _REGEX_FLAG_MAP[ch]
    return f"(?{out})" if out else ""


def _regex_param(pattern, options: str) -> str:
    if isinstance(pattern, Regex):
        pattern, options = pattern.pattern, pattern.options
    if not isinstance(pattern, str):
        raise MqlError("$regex requires a string pattern")
    flags = _regex_flags(options)
    try:
        re.compile(flags + pattern)
    except re.error as e:
        raise MqlError(f"invalid $regex pattern: {e}")
    return flags + pattern


def _comparison(key: str, value, doc: str) -> tuple[str, str]:
    """(SQL expression, param) comparing field ``key`` to a scalar BSON
    value. Wrapper-typed values compare through their Extended JSON
    sub-path (ObjectId via $oid, datetime via $date, binary via
    $binary.base64)."""
    path = _path_sql(key)
    if isinstance(value, ObjectId):
        return f"json_extract({doc}, {path} || '.$oid')", value.raw.hex()
    if isinstance(value, dt.datetime):
        return f"json_extract({doc}, {path} || '.$date')", _iso(value)
    if isinstance(value, uuid.UUID):
        return (f"json_extract({doc}, {path} || '.$binary.base64')",
                base64.b64encode(value.bytes).decode())
    if isinstance(value, (bytes, bytearray, memoryview)):
        return (f"json_extract({doc}, {path} || '.$binary.base64')",
                base64.b64encode(bytes(value)).decode())
    if isinstance(value, Regex):
        raise MqlError("regex values are handled as $regex, not equality")
    if isinstance(value, bool):
        # SQLite JSON extracts true/false as 1/0 (bool==int gap, documented)
        return f"json_extract({doc}, {path})", 1 if value else 0
    if value is None or isinstance(value, (dict, list)):
        raise MqlError(f"cannot compare field {key!r} to "
                       f"{type(value).__name__}")
    return f"json_extract({doc}, {path})", value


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
                raise MqlError(f"operator {op} is not implemented yet")
        return " AND ".join(sqls), params
    return "_id = ?", [id_column_value(value)]


def _translate_operators(key: str, ops: dict, doc: str) -> tuple[str, list]:
    sqls, params = [], []
    for op, arg in ops.items():
        if op in _OPS:
            if op == "$ne":
                expr, param = _comparison(key, arg, doc)
                # $ne also matches documents missing the field (NULL expr)
                sqls.append(f"({expr} IS NULL OR {expr} != ?)")
                params.append(param)
            else:
                expr, param = _comparison(key, arg, doc)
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
                    ors.append(f"json_extract({doc}, {_path_sql(key)}) "
                               f"IS NULL")
                    continue
                expr, param = _comparison(key, v, doc)
                ors.append(f"{expr} = ?")
                params.append(param)
            sqls.append("(" + " OR ".join(ors) + ")")
        elif op == "$exists":
            sqls.append(f"json_type({doc}, {_path_sql(key)}) IS "
                        f"{'NOT ' if arg else ''}NULL")
        elif op == "$regex":
            options = ops.get("$options", "")
            sqls.append(f"regexp(?, json_extract({doc}, {_path_sql(key)}))")
            params.append(_regex_param(arg, options))
        elif op == "$options":
            if "$regex" not in ops:
                raise MqlError("$options requires $regex")
            continue  # consumed by the $regex branch
        elif op == "$elemMatch":
            if not isinstance(arg, dict) or not arg:
                raise MqlError("$elemMatch requires a non-empty document")
            path = _path_sql(key)
            if all(k.startswith("$") for k in arg):
                inner, inner_params = _translate_operators("", arg, "value")
            else:
                inner, inner_params = _translate_expr(arg, "value")
            sqls.append(f"(json_type({doc}, {path}) = 'array' AND EXISTS "
                        f"(SELECT 1 FROM json_each({doc}, {path}) "
                        f"WHERE {inner}))")
            params.extend(inner_params)
        elif op == "$all":
            if not isinstance(arg, list):
                raise MqlError("$all requires an array")
            path = _path_sql(key)
            conds = [f"json_type({doc}, {path}) = 'array'"]
            for v in arg:
                if v is None:
                    conds.append(f"EXISTS (SELECT 1 FROM json_each({doc}, "
                                 f"{path}) WHERE value IS NULL)")
                elif isinstance(v, (dict, list)):
                    raise MqlError("$all with document/array elements is "
                                   "not implemented yet")
                else:
                    conds.append(f"EXISTS (SELECT 1 FROM json_each({doc}, "
                                 f"{path}) WHERE value = ?)")
                    params.append(v)
            sqls.append("(" + " AND ".join(conds) + ")")
        elif op == "$size":
            if not isinstance(arg, int) or isinstance(arg, bool):
                raise MqlError("$size requires an integer")
            path = _path_sql(key)
            sqls.append(f"(json_type({doc}, {path}) = 'array' AND "
                        f"json_array_length({doc}, {path}) = ?)")
            params.append(arg)
        else:
            raise MqlError(f"operator {op} is not implemented yet")
    return " AND ".join(sqls), params


def _translate_field(key: str, value, doc: str) -> tuple[str, list]:
    if key == "_id" and doc == "doc":
        return _translate_id(value)
    if key.startswith("_id.") and doc == "doc":
        raise MqlError("dotted _id paths are not implemented yet")
    if isinstance(value, Regex):
        return (f"regexp(?, json_extract({doc}, {_path_sql(key)}))",
                [_regex_param(value, value.options)])
    if isinstance(value, dict):
        if value and all(k.startswith("$") for k in value):
            return _translate_operators(key, value, doc)
        # exact subdocument equality (order-sensitive text compare)
        return (f"json_extract({doc}, {_path_sql(key)}) = ?",
                [dumps_value(value)])
    if isinstance(value, (list, tuple)):
        # exact array equality (same text-compare caveat)
        return (f"json_extract({doc}, {_path_sql(key)}) = ?",
                [dumps_value(list(value))])
    if value is None:
        # {a: null} matches null and missing (MongoDB semantics)
        return f"json_extract({doc}, {_path_sql(key)}) IS NULL", []
    expr, param = _comparison(key, value, doc)
    return f"{expr} = ?", [param]


def _translate_expr(flt: dict, doc: str) -> tuple[str, list]:
    parts, params = [], []
    for key, value in flt.items():
        if key in ("$and", "$or", "$nor"):
            if not isinstance(value, list) or not value:
                raise MqlError(f"{key} requires a non-empty array")
            subs = [_translate_expr(s, doc) for s in value]
            joiner = " AND " if key == "$and" else " OR "
            sql = "(" + joiner.join(s[0] for s in subs) + ")"
            if key == "$nor":
                sql = f"NOT {sql}"
            parts.append(sql)
            params.extend(p for s in subs for p in s[1])
        elif key.startswith("$"):
            raise MqlError(f"unsupported top-level operator {key}")
        else:
            sql, ps = _translate_field(key, value, doc)
            parts.append(sql)
            params.extend(ps)
    return (" AND ".join(parts) if parts else "1=1"), params


def translate_filter(flt, doc: str = "doc") -> tuple[str, list]:
    """MQL filter document -> (WHERE clause SQL, params). Empty filter
    translates to 1=1. ``doc`` is the SQL expression holding the JSON
    document (``doc`` for collections, ``value`` inside json_each).
    Raises MqlError on unsupported shapes."""
    if flt is None:
        return "1=1", []
    if not isinstance(flt, dict):
        raise MqlError("filter must be a document")
    return _translate_expr(flt, doc)


# -- sort / projection --------------------------------------------------------------------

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
    """Inclusion/exclusion projection on a decoded document, with dotted
    path support. Mixing inclusion and exclusion (except _id: 0) is
    refused like MongoDB does."""
    if not projection:
        return doc
    if not isinstance(projection, dict):
        raise MqlError("projection must be a document")
    non_id = {k: v for k, v in projection.items() if k != "_id"}
    if (any(bool(v) for v in non_id.values())
            and any(not bool(v) for v in non_id.values())):
        raise MqlError("cannot mix inclusion and exclusion in projection")
    inclusion = any(bool(v) for v in projection.values())
    if inclusion:
        out = {}
        for k, v in projection.items():
            if not v or k == "_id":
                continue
            val = _get_path(doc, _path_parts(k))
            if val is not _MISSING:
                _set_path(out, _path_parts(k), copy.deepcopy(val),
                          create=True)
        if projection.get("_id", 1) and "_id" in doc:
            out = {"_id": doc["_id"], **out}
        return out
    out = copy.deepcopy(doc)
    for k, v in projection.items():
        if not v:
            _remove_path(out, _path_parts(k))
    return out


# -- update transformation (runs inside the command's write session) --------------------

def _scalar_op(elem, op: str, arg) -> bool:
    """Operator condition on a scalar array element (for $pull/$elemMatch
    style matching in Python)."""
    if op == "$eq":
        return elem == arg
    if op == "$ne":
        return elem != arg
    if op == "$in":
        return isinstance(arg, list) and elem in arg
    if op in ("$gt", "$gte", "$lt", "$lte"):
        if elem is None or isinstance(elem, (dict, list)):
            return False
        try:
            return {"$gt": elem > arg, "$gte": elem >= arg,
                    "$lt": elem < arg, "$lte": elem <= arg}[op]
        except TypeError:
            return False
    raise MqlError(f"operator {op} is not implemented yet")


def _pull_matches(elem, cond) -> bool:
    if isinstance(cond, dict) and cond:
        if all(k.startswith("$") for k in cond):
            return all(_scalar_op(elem, op, arg)
                       for op, arg in cond.items())
        # subdocument condition: all listed keys must match
        return (isinstance(elem, dict)
                and all(k in elem and elem[k] == v
                        for k, v in cond.items()))
    return elem == cond


def apply_update(doc: dict, u: dict) -> dict:
    """Apply an update document to a decoded document; returns the new
    document. Replacement style (no $-operators) keeps the existing
    _id and refuses to change it. Operators: $set, $unset, $inc, $push,
    $addToSet (with $each), $pull. Raises MqlError on unsupported
    shapes - the caller's write session rolls back, so a failed batch
    is atomic."""
    if not isinstance(u, dict):
        raise MqlError("update document must be an object")
    if not any(k.startswith("$") for k in u):
        if "_id" in u and "_id" in doc and u["_id"] != doc["_id"]:
            raise MqlError("cannot change _id in a replacement update")
        new = {k: copy.deepcopy(v) for k, v in u.items() if k != "_id"}
        if "_id" in doc:
            new = {"_id": doc["_id"], **new}
        return new
    new = copy.deepcopy(doc)
    for op, arg in u.items():
        if op == "$set":
            if not isinstance(arg, dict):
                raise MqlError("$set requires an object")
            for k, v in arg.items():
                if k == "_id" or k.startswith("_id."):
                    raise MqlError("cannot modify _id")
                _set_path(new, _path_parts(k), copy.deepcopy(v),
                          create=True)
        elif op == "$unset":
            if not isinstance(arg, dict):
                raise MqlError("$unset requires an object")
            for k in arg:
                if k == "_id" or k.startswith("_id."):
                    raise MqlError("cannot modify _id")
                _remove_path(new, _path_parts(k))
        elif op == "$inc":
            if not isinstance(arg, dict):
                raise MqlError("$inc requires an object")
            for k, v in arg.items():
                if not isinstance(v, (int, float)) or isinstance(v, bool):
                    raise MqlError("$inc requires numeric values")
                cur = _get_path(new, _path_parts(k))
                if cur is _MISSING or cur is None:
                    _set_path(new, _path_parts(k), v, create=True)
                elif isinstance(cur, bool) or not isinstance(
                        cur, (int, float)):
                    raise MqlError(f"$inc on non-numeric field {k!r}")
                else:
                    _set_path(new, _path_parts(k), cur + v, create=True)
        elif op in ("$push", "$addToSet"):
            if not isinstance(arg, dict):
                raise MqlError(f"{op} requires an object")
            for k, v in arg.items():
                parts = _path_parts(k)
                arr = _get_path(new, parts)
                if arr is _MISSING or arr is None:
                    arr = []
                    _set_path(new, parts, arr, create=True)
                if not isinstance(arr, list):
                    raise MqlError(f"{op} on non-array field {k!r}")
                if isinstance(v, dict) and not any(
                        kk.startswith("$") for kk in v):
                    values = [v]
                elif isinstance(v, dict) and "$each" in v:
                    if not isinstance(v["$each"], list):
                        raise MqlError("$each requires an array")
                    values = v["$each"]
                    extra = [kk for kk in v if kk != "$each"]
                    if extra:
                        raise MqlError(
                            f"$push options {extra} are not implemented")
                elif isinstance(v, dict):
                    raise MqlError(f"{op} with operator document is not "
                                   f"implemented yet")
                else:
                    values = [v]
                for val in values:
                    if op == "$push" or val not in arr:
                        arr.append(copy.deepcopy(val))
        elif op == "$pull":
            if not isinstance(arg, dict):
                raise MqlError("$pull requires an object")
            for k, cond in arg.items():
                parts = _path_parts(k)
                arr = _get_path(new, parts)
                if arr is _MISSING or arr is None:
                    continue
                if not isinstance(arr, list):
                    raise MqlError(f"$pull on non-array field {k!r}")
                arr[:] = [e for e in arr if not _pull_matches(e, cond)]
        else:
            raise MqlError(f"update operator {op} is not implemented yet")
    return new


def upsert_base(q: dict) -> dict:
    """Build the base document for an upsert from the equality fields of
    the query (operator conditions and $-keys are skipped)."""
    base = {}
    for k, v in q.items():
        if k.startswith("$"):
            continue
        if isinstance(v, dict) and any(kk.startswith("$") for kk in v):
            continue
        _set_path(base, _path_parts(k), copy.deepcopy(v), create=True)
    return base


# -- Python-side filter matching (aggregation $match, post-transform stages) ----------
#
# Mirrors translate_filter semantics for documents already decoded in
# Python. Wrapper-typed values (ObjectId/datetime/binary) compare
# natively here - no Extended JSON sub-paths needed. The bool==int and
# cross-type comparison gaps are the same as the SQL path (documented).

def _safe_eq(a, b) -> bool:
    try:
        return bool(a == b)
    except Exception:
        return False


def _safe_cmp(a, b, op: str) -> bool:
    try:
        if op == "$gt":
            return bool(a > b)
        if op == "$gte":
            return bool(a >= b)
        if op == "$lt":
            return bool(a < b)
        if op == "$lte":
            return bool(a <= b)
        return False
    except TypeError:
        return False


def _match_value(cur, missing: bool, value) -> bool:
    """Match one field value (or missing) against a plain MQL value."""
    if isinstance(value, Regex):
        if missing or not isinstance(cur, str):
            return False
        try:
            return bool(re.search(_regex_param(value, value.options), cur))
        except re.error:
            return False
    if isinstance(value, dict):
        # exact subdocument equality (deep, unlike the SQL text compare)
        return (not missing) and isinstance(cur, dict) and _safe_eq(cur, value)
    if isinstance(value, list):
        return (not missing) and _safe_eq(cur, value)
    if value is None:
        return missing or cur is None
    if missing:
        return False
    return _safe_eq(cur, value)


def _match_operators(cur, missing: bool, ops: dict, doc) -> bool:
    for op, arg in ops.items():
        if op in ("$gt", "$gte", "$lt", "$lte"):
            if missing or cur is None or isinstance(cur, (dict, list)):
                return False
            if not _safe_cmp(cur, arg, op):
                return False
        elif op == "$ne":
            if not missing and _match_value(cur, False, arg):
                return False
        elif op == "$in":
            if not isinstance(arg, list):
                raise MqlError("$in requires an array")
            if not any(_match_value(cur, missing, v) for v in arg):
                return False
        elif op == "$exists":
            if bool(arg) == missing:
                return False
        elif op == "$regex":
            options = ops.get("$options", "")
            if missing or not isinstance(cur, str):
                return False
            try:
                if not re.search(_regex_param(arg, options), cur):
                    return False
            except re.error:
                return False
        elif op == "$options":
            if "$regex" not in ops:
                raise MqlError("$options requires $regex")
            continue
        elif op == "$elemMatch":
            if not isinstance(arg, dict) or not arg:
                raise MqlError("$elemMatch requires a non-empty document")
            if missing or not isinstance(cur, list):
                return False
            if all(k.startswith("$") for k in arg):
                if not any(_match_operators(e, False, arg, doc)
                           for e in cur):
                    return False
            else:
                if not any(isinstance(e, dict) and matches_filter(e, arg)
                           for e in cur):
                    return False
        elif op == "$all":
            if not isinstance(arg, list):
                raise MqlError("$all requires an array")
            if missing or not isinstance(cur, list):
                return False
            for v in arg:
                if isinstance(v, (dict, list)):
                    raise MqlError("$all with document/array elements is "
                                   "not implemented yet")
                if not any(_safe_eq(e, v) for e in cur):
                    return False
        elif op == "$size":
            if not isinstance(arg, int) or isinstance(arg, bool):
                raise MqlError("$size requires an integer")
            if missing or not isinstance(cur, list) or len(cur) != arg:
                return False
        else:
            raise MqlError(f"operator {op} is not implemented yet")
    return True


def _match_field(doc, key: str, value) -> bool:
    cur = _get_path(doc, _path_parts(key))
    missing = cur is _MISSING
    if isinstance(value, dict) and value and all(
            k.startswith("$") for k in value):
        return _match_operators(cur, missing, value, doc)
    return _match_value(cur, missing, value)


def matches_filter(doc, flt) -> bool:
    """Python-side MQL filter match on a decoded document. Same
    semantics as translate_filter (null matches null+missing, $ne
    matches missing, non-array fields never match $elemMatch/$all/
    $size). Raises MqlError on unsupported shapes."""
    if not flt:
        return True
    if not isinstance(flt, dict):
        raise MqlError("filter must be a document")
    for key, value in flt.items():
        if key in ("$and", "$or", "$nor"):
            if not isinstance(value, list) or not value:
                raise MqlError(f"{key} requires a non-empty array")
            subs = [matches_filter(doc, s) for s in value]
            if key == "$and" and not all(subs):
                return False
            if key == "$or" and not any(subs):
                return False
            if key == "$nor" and any(subs):
                return False
        elif key.startswith("$"):
            raise MqlError(f"unsupported top-level operator {key}")
        elif not _match_field(doc, key, value):
            return False
    return True
