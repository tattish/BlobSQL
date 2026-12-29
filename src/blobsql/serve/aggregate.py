"""Aggregation pipeline execution (phase 3), ephemeral side.

Deviation from the original design (which mapped stages to SQL GROUP
BY / json_each joins): stages run in Python over documents fetched
through the read path, with leading $match stages additionally pushed
down as a SQL WHERE pre-filter by the caller. Rationale: exact
MongoDB semantics for $group/$unwind/$project combinations are far
easier to guarantee in Python (same precedent as phase 2 moving
updates to fetch-transform), and the ephemeral-side constraint is
unchanged - all compute happens on the locally materialized copy.

Stages: $match, $project (inclusion/exclusion/dotted + field-path and
literal computed fields), $addFields/$set, $group (sum/avg/min/max/
first/last/count/push/addToSet, compound _id keys), $sort, $skip,
$limit, $unwind (with preserveNullAndEmptyArrays/includeArrayIndex),
$count. Expression operators ($add, $concat, ...) are not implemented
yet - clean MqlError. $lookup (deferred by decision), $facet,
$graphLookup, $out, $merge and any unknown stage raise MqlError,
which the frontend maps to a clean BadValue (2).

Known gaps (documented in docs/mongodb-wire.md): cross-type sort and
$min/$max ordering is best-effort (type-name fallback, like the
type-bracketing gap); $sum/$avg ignore non-numeric values; expression
operators are refused.
"""

from __future__ import annotations

import copy
from functools import cmp_to_key

from .mql import (MqlError, _MISSING, _get_path, _path_parts, _remove_path,
                  _set_path, apply_projection, matches_filter)

KNOWN_STAGES = {"$match", "$project", "$addFields", "$set", "$group",
                "$sort", "$skip", "$limit", "$unwind", "$count"}


def validate_pipeline(pipeline) -> None:
    """Fail fast on unknown stages before any data is fetched."""
    if not isinstance(pipeline, list):
        raise MqlError("pipeline must be an array")
    for stage in pipeline:
        if not isinstance(stage, dict) or len(stage) != 1:
            raise MqlError("each pipeline stage must be a single-key "
                           "document")
        name = next(iter(stage))
        if name not in KNOWN_STAGES:
            raise MqlError(f"aggregation stage {name} is not implemented "
                           f"yet")


def _is_expr(v) -> bool:
    return ((isinstance(v, str) and v.startswith("$"))
            or (isinstance(v, dict) and any(k.startswith("$") for k in v)))


def _eval_expr(expr, doc):
    """Evaluate a stage expression: "$path" field references and
    literals. Operator expressions are refused (not implemented yet).
    Missing paths evaluate to None like MongoDB nulls."""
    if isinstance(expr, str) and expr.startswith("$"):
        if expr == "$":
            return doc
        val = _get_path(doc, _path_parts(expr[1:]))
        return None if val is _MISSING else val
    if isinstance(expr, dict) and any(k.startswith("$") for k in expr):
        raise MqlError("expression operators are not implemented yet")
    return copy.deepcopy(expr)


# -- stages ------------------------------------------------------------------------------

def _stage_project(doc, spec):
    if not isinstance(spec, dict) or not spec:
        raise MqlError("$project requires a non-empty document")
    if all(v in (0, 1, False, True) for v in spec.values()):
        return apply_projection(doc, spec)
    # computed mode: truthy scalars include, expressions compute
    out = {}
    for k, v in spec.items():
        if k == "_id":
            continue
        if _is_expr(v):
            val = _eval_expr(v, doc)
            _set_path(out, _path_parts(k), val, create=True)
        elif v:
            cur = _get_path(doc, _path_parts(k))
            if cur is not _MISSING:
                _set_path(out, _path_parts(k), copy.deepcopy(cur),
                          create=True)
        else:
            raise MqlError("cannot mix inclusion and exclusion in "
                           "$project")
    if "_id" in spec:
        id_spec = spec["_id"]
        if _is_expr(id_spec):
            out["_id"] = _eval_expr(id_spec, doc)
        elif id_spec and "_id" in doc:
            out = {"_id": doc["_id"], **out}
    elif "_id" in doc:
        out = {"_id": doc["_id"], **out}
    return out


def _stage_add_fields(doc, spec):
    if not isinstance(spec, dict) or not spec:
        raise MqlError("$addFields requires a non-empty document")
    out = copy.deepcopy(doc)
    for k, v in spec.items():
        _set_path(out, _path_parts(k), _eval_expr(v, doc), create=True)
    return out


def _freeze(v):
    """Hashable canonical form for group keys and $addToSet (dict key
    order preserved, like BSON document equality)."""
    if isinstance(v, dict):
        return ("doc", tuple((k, _freeze(x)) for k, x in v.items()))
    if isinstance(v, list):
        return ("list", tuple(_freeze(x) for x in v))
    return ("val", v)


_ACCUMULATORS = {"$sum", "$avg", "$min", "$max", "$first", "$last",
                 "$count", "$push", "$addToSet"}


def _eval_group_id(expr, doc):
    """$group _id expression: null, "$path", literal, or a compound
    document of expressions."""
    if expr is None:
        return None
    if isinstance(expr, str) and expr.startswith("$"):
        return _eval_expr(expr, doc)
    if isinstance(expr, dict):
        if any(k.startswith("$") for k in expr):
            raise MqlError("expression operators are not implemented yet")
        return {k: _eval_expr(v, doc) for k, v in expr.items()}
    return copy.deepcopy(expr)


def _stage_group(docs, spec):
    if not isinstance(spec, dict) or "_id" not in spec:
        raise MqlError("$group requires an _id expression")
    id_expr = spec["_id"]
    accs = {k: v for k, v in spec.items() if k != "_id"}
    for k, a in accs.items():
        if k.startswith("$"):
            raise MqlError(f"invalid $group field name {k!r}")
        if not isinstance(a, dict) or len(a) != 1:
            raise MqlError(f"$group accumulator for {k!r} must be a "
                           f"single-operator document")
        op = next(iter(a))
        if op not in _ACCUMULATORS:
            raise MqlError(f"accumulator {op} is not implemented yet")
        if op == "$count" and a[op] not in ({}, None):
            raise MqlError("$count takes no expression")
    groups: dict = {}
    order: list = []
    for d in docs:
        key = _eval_group_id(id_expr, d)
        fkey = _freeze(key)
        if fkey not in groups:
            groups[fkey] = {"key": key, "vals": {k: [] for k in accs},
                            "count": 0}
            order.append(fkey)
        g = groups[fkey]
        g["count"] += 1
        for k, a in accs.items():
            op, expr = next(iter(a.items()))
            if op == "$count":
                continue
            val = _eval_expr(expr, d)
            if val is _MISSING or val is None:
                if op in ("$first", "$last"):
                    g["vals"][k].append(None)
                continue  # $sum/$avg/$min/$max/$push/$addToSet skip nulls
            g["vals"][k].append(val)
    out = []
    for fkey in order:
        g = groups[fkey]
        doc = {"_id": g["key"]}
        for k, a in accs.items():
            op = next(iter(a))
            vals = g["vals"][k]
            if op == "$count":
                doc[k] = g["count"]
            elif op == "$sum":
                doc[k] = sum(v for v in vals
                             if isinstance(v, (int, float))
                             and not isinstance(v, bool))
            elif op == "$avg":
                nums = [v for v in vals if isinstance(v, (int, float))
                        and not isinstance(v, bool)]
                doc[k] = (sum(nums) / len(nums)) if nums else None
            elif op == "$min":
                doc[k] = _extreme(vals, min)
            elif op == "$max":
                doc[k] = _extreme(vals, max)
            elif op == "$first":
                doc[k] = vals[0] if vals else None
            elif op == "$last":
                doc[k] = vals[-1] if vals else None
            elif op == "$push":
                doc[k] = vals
            elif op == "$addToSet":
                seen = set()
                uniq = []
                for v in vals:
                    fv = _freeze(v)
                    if fv not in seen:
                        seen.add(fv)
                        uniq.append(v)
                doc[k] = uniq
        out.append(doc)
    return out


def _extreme(vals, fn):
    """min/max with a best-effort cross-type fallback (type-bracketing
    gap, documented)."""
    best = None
    for v in vals:
        if best is None:
            best = v
            continue
        try:
            if fn(v, best) is v:
                best = v
        except TypeError:
            if type(v).__name__ < type(best).__name__:
                best = v
    return best


def _safe_cmp(a, b) -> int:
    if a is None and b is None:
        return 0
    if a is None:
        return -1
    if b is None:
        return 1
    try:
        return (a > b) - (a < b)
    except TypeError:
        ta, tb = type(a).__name__, type(b).__name__
        return (ta > tb) - (ta < tb)


def _stage_sort(docs, spec):
    if not isinstance(spec, dict) or not spec:
        raise MqlError("$sort requires a non-empty document")
    keys = []
    for k, direction in spec.items():
        if direction in (1, 1.0, True):
            keys.append((k, 1))
        elif direction in (-1, -1.0, False):
            keys.append((k, -1))
        else:
            raise MqlError(f"bad $sort direction {direction!r} for {k!r}")

    def cmp(a, b):
        for k, direction in keys:
            va = _get_path(a, _path_parts(k))
            vb = _get_path(b, _path_parts(k))
            va = None if va is _MISSING else va
            vb = None if vb is _MISSING else vb
            c = _safe_cmp(va, vb)
            if c:
                return c * direction
        return 0

    return sorted(docs, key=cmp_to_key(cmp))


def _stage_unwind(docs, spec):
    if isinstance(spec, str):
        path, preserve, index_field = spec, False, None
    elif isinstance(spec, dict):
        path = spec.get("path")
        preserve = bool(spec.get("preserveNullAndEmptyArrays"))
        index_field = spec.get("includeArrayIndex")
        extra = [k for k in spec if k not in ("path",
                                              "preserveNullAndEmptyArrays",
                                              "includeArrayIndex")]
        if extra:
            raise MqlError(f"$unwind options {extra} are not implemented")
    else:
        raise MqlError("$unwind requires a path string or document")
    if not isinstance(path, str) or not path.startswith("$"):
        raise MqlError("$unwind path must be a field path string")
    if index_field is not None and not isinstance(index_field, str):
        raise MqlError("includeArrayIndex must be a string")
    parts = _path_parts(path[1:])
    out = []
    for d in docs:
        arr = _get_path(d, parts)
        if isinstance(arr, list) and arr:
            for i, e in enumerate(arr):
                nd = copy.deepcopy(d)
                _set_path(nd, parts, copy.deepcopy(e), create=True)
                if index_field:
                    _set_path(nd, _path_parts(index_field), i, create=True)
                out.append(nd)
        elif arr is _MISSING or arr is None or arr == []:
            if preserve:
                out.append(copy.deepcopy(d))
        else:
            # non-array scalar: MongoDB treats it as a single element
            out.append(copy.deepcopy(d))
    return out


def run_pipeline(docs, pipeline) -> list:
    """Execute a validated pipeline over decoded documents."""
    out = list(docs)
    for stage in pipeline:
        name, spec = next(iter(stage.items()))
        if name == "$match":
            if not isinstance(spec, dict):
                raise MqlError("$match requires a document")
            out = [d for d in out if matches_filter(d, spec)]
        elif name == "$project":
            out = [_stage_project(d, spec) for d in out]
        elif name in ("$addFields", "$set"):
            out = [_stage_add_fields(d, spec) for d in out]
        elif name == "$group":
            out = _stage_group(out, spec)
        elif name == "$sort":
            out = _stage_sort(out, spec)
        elif name == "$skip":
            if not isinstance(spec, int) or isinstance(spec, bool) \
                    or spec < 0:
                raise MqlError("$skip requires a non-negative integer")
            out = out[spec:]
        elif name == "$limit":
            if not isinstance(spec, int) or isinstance(spec, bool) \
                    or spec <= 0:
                raise MqlError("$limit requires a positive integer")
            out = out[:spec]
        elif name == "$unwind":
            out = _stage_unwind(out, spec)
        elif name == "$count":
            if not isinstance(spec, str) or not spec:
                raise MqlError("$count requires a field name string")
            out = [{spec: len(out)}]
        else:
            raise MqlError(f"aggregation stage {name} is not implemented "
                           f"yet")
    return out
