"""Array SQL surface for the pgwire frontend (phase 3 of docs/pgwire-arrays.md).

Two pieces:

1. ``rewrite_array_sql`` - a quote-aware rewrite pass (scanner pattern
   from pgwire.translate_params, NOT the regex-based rewrite_sql) that
   translates PostgreSQL array syntax into SQLite JSON equivalents:
   subscripts ``arr[1]`` (1-based) -> ``json_extract(arr_json(arr),
   '$[0]')``, ``= ANY(a)`` -> ``IN (SELECT value FROM json_each(...))``,
   comparison ANY/ALL via min/max subqueries, ``unnest(a)`` in FROM
   position -> ``json_each(arr_json(a))``, ``ARRAY[...]`` literals ->
   PG literal text, and ``@>`` / ``<@`` / ``&&`` -> registered
   containment functions. DDL statements are excluded (SQLite accepts
   array type declarations natively). Unsupported shapes raise
   UnsupportedStatement (0A000) - never silent misrerites.

2. ``register_array_functions`` - per-connection SQLite functions
   operating on the JSON storage form: arr_json (lenient normalizer:
   accepts JSON text or raw PG literals), pg_arr_contains /
   pg_arr_contained / pg_arr_overlap, and the PG-named array_length,
   cardinality, array_upper, array_lower, array_position,
   array_to_string, string_to_array, array_cat, array_append,
   array_prepend, array_remove. Array-returning functions emit PG
   literal text (displays correctly on the wire; arr_json normalizes
   it downstream).

Known documented gaps: ``||`` is NOT rewritten (it is SQLite's string
concat - use array_cat); ``= ALL(a)`` and ``!= ANY(a)`` are refused
(they need left-operand capture); subscripts must be integer literals;
array slices are refused; unnest is FROM-position only (select from
the ``value`` column); arr_json's literal->JSON element typing is
heuristic (numbers-if-all-numeric); NULL semantics of min/max ANY/ALL
rewrites differ from PG on arrays containing NULLs; boolean function
results come back as 1/0 integers.
"""

from __future__ import annotations

import json

from . import (InvalidParameterValue, InvalidTextRepresentation,
               UnsupportedStatement, first_keyword)
from .arrays import _dims_of, _needs_quotes, parse_array_literal

OID_TEXT = 25

# -- tokenizer (quote-aware; strings/comments are single tokens) -----------


class _Tok:
    __slots__ = ("kind", "text")

    def __init__(self, kind: str, text: str):
        self.kind = kind
        self.text = text


_MULTI_OPS = ("!=", "<>", "<=", ">=", "::", "@>", "<@", "&&", "||")
_WS_CHARS = " \t\n\r\f\v"


def _scan(sql: str) -> list[_Tok]:
    toks: list[_Tok] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch in _WS_CHARS:
            j = i + 1
            while j < n and sql[j] in _WS_CHARS:
                j += 1
            toks.append(_Tok("ws", sql[i:j]))
            i = j
        elif ch == "-" and sql[i + 1:i + 2] == "-":
            j = sql.find("\n", i)
            j = n if j < 0 else j
            toks.append(_Tok("comment", sql[i:j]))
            i = j
        elif ch == "/" and sql[i + 1:i + 2] == "*":
            j = sql.find("*/", i + 2)
            j = n if j < 0 else j + 2
            toks.append(_Tok("comment", sql[i:j]))
            i = j
        elif ch == "'":
            j = i + 1
            while j < n:
                if sql[j] == "'":
                    if sql[j + 1:j + 2] == "'":
                        j += 2
                        continue
                    j += 1
                    break
                j += 1
            toks.append(_Tok("str", sql[i:j]))
            i = j
        elif ch == '"':
            j = i + 1
            while j < n:
                if sql[j] == '"':
                    if sql[j + 1:j + 2] == '"':
                        j += 2
                        continue
                    j += 1
                    break
                j += 1
            toks.append(_Tok("qident", sql[i:j]))
            i = j
        elif ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (sql[j].isalnum() or sql[j] in "_$"):
                j += 1
            toks.append(_Tok("word", sql[i:j]))
            i = j
        elif ch.isdigit() or (ch == "." and sql[i + 1:i + 2].isdigit()):
            j = i + 1
            while j < n and (sql[j].isdigit() or sql[j] == "."):
                j += 1
            toks.append(_Tok("num", sql[i:j]))
            i = j
        else:
            two = sql[i:i + 2]
            if two in _MULTI_OPS:
                toks.append(_Tok("op", two))
                i += 2
            elif ch in "=<>+-*/%^":
                toks.append(_Tok("op", ch))
                i += 1
            else:
                toks.append(_Tok("punct", ch))
                i += 1
    return toks


def _next_sig(toks: list[_Tok], i: int) -> int:
    j = i + 1
    while j < len(toks) and toks[j].kind in ("ws", "comment"):
        j += 1
    return j


def _prev_sig(toks: list[_Tok], i: int) -> int:
    j = i - 1
    while j >= 0 and toks[j].kind in ("ws", "comment"):
        j -= 1
    return j


def _match(toks: list[_Tok], i: int, open_ch: str, close_ch: str) -> int:
    """Index of the close punct matching toks[i] (which must be open_ch)."""
    depth = 0
    for k in range(i, len(toks)):
        t = toks[k]
        if t.kind == "punct" and t.text == open_ch:
            depth += 1
        elif t.kind == "punct" and t.text == close_ch:
            depth -= 1
            if depth == 0:
                return k
    raise UnsupportedStatement("unbalanced brackets in array expression")


# Words that are never subscript bases (SQL keywords). Quoted identifiers
# bypass this check.
_KEYWORDS = frozenset("""
SELECT FROM WHERE GROUP ORDER BY HAVING LIMIT OFFSET INSERT INTO VALUES SET
UPDATE DELETE CREATE ALTER DROP TABLE INDEX VIEW TRIGGER WITH RECURSIVE AS
AND OR NOT IN IS NULL TRUE FALSE CASE WHEN THEN ELSE END JOIN LEFT RIGHT
FULL INNER OUTER CROSS ON USING DISTINCT ALL ANY SOME EXISTS BETWEEN LIKE
ILIKE ESCAPE UNION INTERSECT EXCEPT RETURNING BEGIN COMMIT ROLLBACK
SAVEPOINT RELEASE START TRANSACTION ISOLATION LEVEL READ WRITE ONLY CAST
COLLATE ASC DESC NULLS FIRST LAST FILTER OVER PARTITION ROWS RANGE
PRECEDING FOLLOWING CURRENT ROW UNBOUNDED EXCLUDE TIES OTHERS GROUPS
""".split())

_DDL_KEYWORDS = frozenset({"CREATE", "ALTER", "DROP"})


def _integer_subscript(inner: list[_Tok]) -> int:
    """Bracket content -> int subscript, or a clean error."""
    if any(t.kind == "punct" and t.text == ":" for t in inner):
        raise UnsupportedStatement("array slices are not supported yet")
    neg = False
    if inner and inner[0].kind == "op" and inner[0].text == "-":
        neg = True
        inner = inner[1:]
    if len(inner) != 1 or inner[0].kind != "num" or "." in inner[0].text:
        raise UnsupportedStatement(
            "array subscripts must be integer literals")
    v = int(inner[0].text)
    return -v if neg else v


def _sql_str_value(tok: _Tok) -> str:
    """STR token ('it''s') -> Python string (it's)."""
    return tok.text[1:-1].replace("''", "'")


def _generic_literal(values: list) -> str:
    """Python values -> PG array literal text (generic element encoding)."""
    parts: list[str] = []
    for v in values:
        if isinstance(v, list):
            parts.append(_generic_literal(v))
        elif v is None:
            parts.append("NULL")
        elif isinstance(v, bool):
            parts.append("t" if v else "f")
        elif isinstance(v, float):
            parts.append(repr(v))
        elif isinstance(v, int):
            parts.append(str(v))
        else:
            s = str(v)
            if _needs_quotes(s):
                parts.append('"' + s.replace("\\", "\\\\")
                             .replace('"', '\\"') + '"')
            else:
                parts.append(s)
    return "{" + ",".join(parts) + "}"


def _array_literal(toks: list[_Tok], j: int) -> tuple[str, int]:
    """toks[j] is the '[' of ARRAY[...]; returns (literal text, end idx).

    Elements must be literals: numbers, strings, NULL, TRUE/FALSE (with
    optional leading '-'). Anything else is a clean 0A000.
    """
    m = _match(toks, j, "[", "]")
    inner = [t for t in toks[j + 1:m] if t.kind not in ("ws", "comment")]
    values: list = []
    expect_elem = True
    k = 0
    while k < len(inner):
        t = inner[k]
        if expect_elem:
            if t.kind == "num":
                values.append(float(t.text) if "." in t.text
                              else int(t.text))
                k += 1
            elif t.kind == "str":
                values.append(_sql_str_value(t))
                k += 1
            elif t.kind == "word" and t.text.upper() == "NULL":
                values.append(None)
                k += 1
            elif t.kind == "word" and t.text.upper() in ("TRUE", "FALSE"):
                values.append(t.text.upper() == "TRUE")
                k += 1
            elif t.kind == "op" and t.text == "-":
                if k + 1 < len(inner) and inner[k + 1].kind == "num":
                    txt = inner[k + 1].text
                    values.append(-(float(txt) if "." in txt
                                    else int(txt)))
                    k += 2
                else:
                    raise UnsupportedStatement(
                        "ARRAY literal elements must be literals")
            elif t.kind == "word" and t.text.upper() == "ARRAY":
                raise UnsupportedStatement(
                    "nested ARRAY literals are not supported yet")
            else:
                raise UnsupportedStatement(
                    "ARRAY literal elements must be literals (numbers, "
                    "strings, NULL, TRUE/FALSE)")
            expect_elem = False
        else:
            if t.kind == "punct" and t.text == ",":
                expect_elem = True
                k += 1
            else:
                raise UnsupportedStatement("malformed ARRAY literal")
    if expect_elem and values:
        raise UnsupportedStatement("malformed ARRAY literal (trailing comma)")
    return _generic_literal(values), m + 1


# -- rewrite pass ------------------------------------------------------------


def rewrite_array_sql(sql: str) -> str:
    """Translate PG array syntax in a client statement to SQLite JSON
    equivalents. DDL passes through unchanged."""
    kw = first_keyword(sql)
    if not kw or kw.upper() in _DDL_KEYWORDS:
        return sql
    toks = _scan(sql)
    n = len(toks)
    out: list[str] = []
    mark: dict[int, int] = {}  # token index -> len(out) before emitting it
    i = 0
    depth = 0
    in_from = False
    while i < n:
        t = toks[i]
        if t.kind in ("ws", "comment"):
            out.append(t.text)
            i += 1
            continue
        mark[i] = len(out)
        if t.kind == "punct" and t.text == "(":
            depth += 1
        elif t.kind == "punct" and t.text == ")":
            depth = max(0, depth - 1)
        if t.kind == "word":
            w = t.text.upper()
            if depth == 0:
                if w == "FROM":
                    in_from = True
                elif w in ("WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET",
                           "HAVING", "UNION", "INTERSECT", "EXCEPT",
                           "RETURNING", "SET", "VALUES"):
                    in_from = False
            # ARRAY[...] literal
            if w == "ARRAY":
                j = _next_sig(toks, i)
                if j < n and toks[j].kind == "punct" and toks[j].text == "[":
                    text, end = _array_literal(toks, j)
                    out.append("'" + text.replace("'", "''") + "'")
                    i = end
                    continue
            # unnest(...) in FROM position
            if w == "UNNEST":
                j = _next_sig(toks, i)
                if j < n and toks[j].kind == "punct" and toks[j].text == "(":
                    k = _match(toks, j, "(", ")")
                    p = _prev_sig(toks, i)
                    pw = (toks[p].text.upper()
                          if p >= 0 and toks[p].kind == "word" else "")
                    pp = (toks[p].text
                          if p >= 0 and toks[p].kind == "punct" else "")
                    if not (in_from and (pw in ("FROM", "JOIN")
                                         or pp == ",")):
                        raise UnsupportedStatement(
                            "unnest() is only supported in FROM position "
                            "(e.g. FROM t, unnest(t.arr)); select from the "
                            "'value' column")
                    inner = "".join(x.text for x in toks[j + 1:k])
                    out.append("json_each(arr_json(" + inner + "))")
                    i = k + 1
                    continue
            # subscript: base [int] ([int] ...)
            if ((t.kind == "word" and w not in _KEYWORDS)
                    or t.kind == "qident"):
                p = _prev_sig(toks, i)
                if not (p >= 0 and toks[p].kind == "word"
                        and toks[p].text.upper() == "AS"):
                    bend, btext = _subscript_base(toks, i)
                    j = _next_sig(toks, bend)
                    if (j < n and toks[j].kind == "punct"
                            and toks[j].text == "["):
                        nums: list[int] = []
                        k = j
                        last = j  # last consumed token (for ws preservation)
                        while (k < n and toks[k].kind == "punct"
                               and toks[k].text == "["):
                            m = _match(toks, k, "[", "]")
                            inner = [x for x in toks[k + 1:m]
                                     if x.kind not in ("ws", "comment")]
                            if not inner:
                                break  # empty brackets: type declaration
                            nums.append(_integer_subscript(inner))
                            last = m
                            k = _next_sig(toks, m)
                        if nums:
                            if any(x < 1 for x in nums):
                                out.append("NULL")  # out of range (lb=1)
                            else:
                                path = "".join(f"[{x - 1}]" for x in nums)
                                out.append(f"json_extract(arr_json({btext}), "
                                           f"'${path}')")
                            i = last + 1
                            continue
        # comparison ANY/ALL
        if t.kind == "op" and t.text in ("=", "!=", "<>", "<", "<=", ">",
                                         ">="):
            j = _next_sig(toks, i)
            if (j < n and toks[j].kind == "word"
                    and toks[j].text.upper() in ("ANY", "ALL")):
                k = _next_sig(toks, j)
                if k < n and toks[k].kind == "punct" and toks[k].text == "(":
                    m = _match(toks, k, "(", ")")
                    inner = "".join(x.text for x in toks[k + 1:m])
                    q = f"json_each(arr_json({inner}))"
                    anyall = toks[j].text.upper()
                    op = t.text
                    if anyall == "ANY":
                        repl = {
                            "=": f"IN (SELECT value FROM {q})",
                            "<": f"< (SELECT max(value) FROM {q})",
                            "<=": f"<= (SELECT max(value) FROM {q})",
                            ">": f"> (SELECT min(value) FROM {q})",
                            ">=": f">= (SELECT min(value) FROM {q})",
                        }.get(op)
                        if repl is None:
                            raise UnsupportedStatement(
                                "!= ANY(array) is not supported yet")
                    else:
                        repl = {
                            "!=": f"NOT IN (SELECT value FROM {q})",
                            "<>": f"NOT IN (SELECT value FROM {q})",
                            "<": f"< (SELECT min(value) FROM {q})",
                            "<=": f"<= (SELECT min(value) FROM {q})",
                            ">": f"> (SELECT max(value) FROM {q})",
                            ">=": f">= (SELECT max(value) FROM {q})",
                        }.get(op)
                        if repl is None:
                            raise UnsupportedStatement(
                                "= ALL(array) is not supported yet")
                    out.append(repl)
                    i = m + 1
                    continue
        # containment / overlap operators
        if t.kind == "op" and t.text in ("@>", "<@", "&&"):
            p = _prev_sig(toks, i)
            if p < 0 or toks[p].kind not in ("word", "qident"):
                raise UnsupportedStatement(
                    f"{t.text} left operand must be a column reference")
            lend, ltext = p, toks[p].text
            p2 = _prev_sig(toks, p)
            if (p2 >= 0 and toks[p2].kind == "punct"
                    and toks[p2].text == "."):
                p3 = _prev_sig(toks, p2)
                if p3 >= 0 and toks[p3].kind in ("word", "qident"):
                    lend, ltext = p3, toks[p3].text + "." + toks[p].text
            if (toks[lend].kind == "word"
                    and toks[lend].text.upper() in _KEYWORDS):
                raise UnsupportedStatement(
                    f"{t.text} left operand must be a column reference")
            j = _next_sig(toks, i)
            if j >= n:
                raise UnsupportedStatement(f"{t.text} missing right operand")
            rt = toks[j]
            if rt.kind == "word" and rt.text.upper() == "ARRAY":
                bj = _next_sig(toks, j)
                if bj < n and toks[bj].kind == "punct" \
                        and toks[bj].text == "[":
                    rtext, rend = _array_literal(toks, bj)
                    rtext = "'" + rtext.replace("'", "''") + "'"
                else:
                    raise UnsupportedStatement(
                        f"{t.text} right operand: malformed ARRAY literal")
            elif rt.kind in ("word", "qident"):
                rend, rtext = j, rt.text
                j2 = _next_sig(toks, j)
                if (j2 < n and toks[j2].kind == "punct"
                        and toks[j2].text == "."):
                    j3 = _next_sig(toks, j2)
                    if j3 < n and toks[j3].kind in ("word", "qident"):
                        rend, rtext = j3, rt.text + "." + toks[j3].text
            elif rt.kind == "punct" and rt.text == "(":
                m2 = _match(toks, j, "(", ")")
                rtext = "(" + "".join(x.text for x in toks[j + 1:m2]) + ")"
                rend = m2
            elif rt.kind == "str":
                rtext, rend = rt.text, j
            else:
                raise UnsupportedStatement(
                    f"{t.text} right operand must be a column, literal, "
                    f"or parenthesized expression")
            fname = {"@>": "pg_arr_contains", "<@": "pg_arr_contained",
                     "&&": "pg_arr_overlap"}[t.text]
            del out[mark[lend]:]
            out.append(f"{fname}(arr_json({ltext}), arr_json({rtext}))")
            i = rend + 1
            continue
        out.append(t.text)
        i += 1
    return "".join(out)


def _subscript_base(toks: list[_Tok], i: int) -> tuple[int, str]:
    """Identifier (optionally qualified a.b) at i -> (end idx, text)."""
    j = _next_sig(toks, i)
    if (j < len(toks) and toks[j].kind == "punct" and toks[j].text == "."):
        j2 = _next_sig(toks, j)
        if j2 < len(toks) and toks[j2].kind in ("word", "qident"):
            return j2, toks[i].text + "." + toks[j2].text
    return i, toks[i].text


# -- registered functions ----------------------------------------------------


def _arr_json_impl(v):
    """Lenient normalizer: JSON text or raw PG literal -> JSON text.

    Literal->JSON element typing is heuristic: elements that all parse
    as numbers become JSON numbers, everything else stays strings
    (quoted numerics in text[] literals are mis-typed - documented).
    """
    if v is None:
        return None
    if isinstance(v, (bytes, bytearray, memoryview)):
        v = bytes(v).decode("utf-8", "replace")
    s = str(v).strip()
    if not s:
        return None
    if s.startswith("{"):
        try:
            vals = parse_array_literal(s, OID_TEXT)  # elements as strings
        except InvalidTextRepresentation as exc:
            # Not an array literal - maybe a JSON object (jsonb column
            # or jsonb containment literal). Valid JSON passes through
            # as-is; otherwise re-raise the array-literal error.
            try:
                json.loads(s)
            except json.JSONDecodeError:
                raise exc
            return s

        def conv(x):
            if isinstance(x, list):
                return [conv(y) for y in x]
            if x is None:
                return None
            t = x.strip()
            try:
                return int(t)
            except ValueError:
                pass
            try:
                return float(t)
            except ValueError:
                pass
            return x

        return json.dumps(conv(vals), ensure_ascii=False,
                          separators=(",", ":"))
    try:
        json.loads(s)
    except json.JSONDecodeError:
        raise InvalidTextRepresentation(f"invalid array value: {s!r}")
    return s


def _load(v):
    """Function argument -> nested lists (None stays None)."""
    if v is None:
        return None
    return json.loads(_arr_json_impl(v))


def _sql_to_json(v):
    """SQL function argument -> JSON-storable value."""
    if v is None:
        return None
    if isinstance(v, bytes):
        return "\\x" + bytes(v).hex()
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return v
    return str(v)


def _json_eq(a, b) -> bool:
    """Element equality; bools are distinct from ints (True != 1)."""
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, bool) or isinstance(b, bool):
        if isinstance(a, bool) and isinstance(b, bool):
            return a == b
        if isinstance(a, bool) and isinstance(b, str):
            return a == (b.lower() in ("t", "true", "1", "on", "yes"))
        if isinstance(b, bool) and isinstance(a, str):
            return b == (a.lower() in ("t", "true", "1", "on", "yes"))
        return False
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return a == b
    if isinstance(a, str) and isinstance(b, str):
        return a == b
    return False


def _jsonb_contains(a, b) -> bool:
    """jsonb containment (a @> b), PG semantics: object key subset
    (recursive), array element containment (duplicate-insensitive),
    scalar equality. JSON null equals JSON null."""
    if isinstance(a, dict) and isinstance(b, dict):
        return all(k in a and _jsonb_contains(a[k], b[k]) for k in b)
    if isinstance(a, list) and isinstance(b, list):
        return all(any(_jsonb_contains(x, e) for x in a) for e in b)
    if isinstance(a, (dict, list)) or isinstance(b, (dict, list)):
        return False
    return _json_eq(a, b)


def _f_arr_json(v):
    return _arr_json_impl(v)


def _f_contains(a, b):
    """a @> b: dict+dict dispatches to jsonb containment, list+list is
    multiset containment (each b element matches a distinct a element).
    Returns 1/0 (SQLite has no bool)."""
    la, lb = _load(a), _load(b)
    if la is None or lb is None:
        return None
    if isinstance(la, dict) and isinstance(lb, dict):
        return 1 if _jsonb_contains(la, lb) else 0
    if not isinstance(la, list) or not isinstance(lb, list):
        return 0
    used = [False] * len(la)
    for e in lb:
        found = False
        for idx, x in enumerate(la):
            if not used[idx] and _json_eq(x, e):
                used[idx] = True
                found = True
                break
        if not found:
            return 0
    return 1


def _f_jsonb_contains(a, b):
    """jsonb_contains(a, b) SQL function: jsonb containment, 1/0/NULL."""
    la, lb = _load(a), _load(b)
    if la is None or lb is None:
        return None
    if not isinstance(la, dict) or not isinstance(lb, dict):
        return 0
    return 1 if _jsonb_contains(la, lb) else 0


def _f_contained(a, b):
    return _f_contains(b, a)


def _f_overlap(a, b):
    la, lb = _load(a), _load(b)
    if la is None or lb is None:
        return None
    if not isinstance(la, list) or not isinstance(lb, list):
        return 0
    for e in lb:
        for x in la:
            if _json_eq(x, e):
                return 1
    return 0


def _dims_or_none(la):
    if not isinstance(la, list) or not la:
        return None
    try:
        return _dims_of(la)
    except InvalidTextRepresentation:
        return None


def _f_array_length(a, dim):
    la = _load(a)
    dims = _dims_or_none(la)
    if dims is None:
        return None
    try:
        d = int(dim)
    except (TypeError, ValueError):
        return None
    return dims[d - 1] if 1 <= d <= len(dims) else None


def _f_array_upper(a, dim):
    return _f_array_length(a, dim)


def _f_array_lower(a, dim):
    la = _load(a)
    dims = _dims_or_none(la)
    if dims is None:
        return None
    try:
        d = int(dim)
    except (TypeError, ValueError):
        return None
    return 1 if 1 <= d <= len(dims) else None


def _f_cardinality(a):
    la = _load(a)
    if la is None or not isinstance(la, list):
        return None

    def count(v):
        if isinstance(v, list):
            return sum(count(x) for x in v)
        return 1

    return count(la)


def _f_array_position(a, elem):
    la = _load(a)
    if la is None or not isinstance(la, list):
        return None
    e = _sql_to_json(elem)
    for idx, x in enumerate(la):
        if isinstance(x, list):
            continue  # 1-D only (documented)
        if _json_eq(x, e):
            return idx + 1
    return None


def _f_array_to_string(a, delim, null_str=None):
    la = _load(a)
    if la is None or not isinstance(la, list):
        return None
    parts: list[str] = []

    def flat(v):
        if isinstance(v, list):
            for x in v:
                flat(x)
        elif v is None:
            if null_str is not None:
                parts.append(str(null_str))
        elif isinstance(v, bool):
            parts.append("t" if v else "f")
        elif isinstance(v, float):
            parts.append(repr(v))
        else:
            parts.append(str(v))

    flat(la)
    return str(delim).join(parts)


def _f_string_to_array(s, delim, null_str=None):
    if s is None or delim is None:
        return None
    d = str(delim)
    if d == "":
        raise InvalidParameterValue("delimiter must not be empty")
    values = []
    for p in str(s).split(d):
        if null_str is not None and p == str(null_str):
            values.append(None)
        elif null_str is None and p == "":
            values.append(None)  # documented choice for empty substrings
        else:
            values.append(p)
    return _generic_literal(values)


def _check_1d(la, fname):
    if any(isinstance(x, list) for x in la):
        raise UnsupportedStatement(
            f"{fname} on multidimensional arrays is not supported")


def _f_array_cat(a, b):
    la, lb = _load(a), _load(b)
    if la is None or lb is None:
        return None
    if not isinstance(la, list) or not isinstance(lb, list):
        return None
    _check_1d(la, "array_cat")
    _check_1d(lb, "array_cat")
    return _generic_literal(la + lb)


def _f_array_append(a, elem):
    la = _load(a)
    if la is None or not isinstance(la, list):
        return None
    _check_1d(la, "array_append")
    return _generic_literal(la + [_sql_to_json(elem)])


def _f_array_prepend(elem, a):
    la = _load(a)
    if la is None or not isinstance(la, list):
        return None
    _check_1d(la, "array_prepend")
    return _generic_literal([_sql_to_json(elem)] + la)


def _f_array_remove(a, elem):
    la = _load(a)
    if la is None or not isinstance(la, list):
        return None
    e = _sql_to_json(elem)
    return _generic_literal([x for x in la if not _json_eq(x, e)])


def register_array_functions(conn) -> None:
    """Register the array SQL functions on a connection (deterministic,
    so they are usable in indexes and generated columns)."""
    fn = conn.create_function
    fn("arr_json", 1, _f_arr_json, deterministic=True)
    fn("pg_arr_contains", 2, _f_contains, deterministic=True)
    fn("jsonb_contains", 2, _f_jsonb_contains, deterministic=True)
    fn("pg_arr_contained", 2, _f_contained, deterministic=True)
    fn("pg_arr_overlap", 2, _f_overlap, deterministic=True)
    fn("array_length", 2, _f_array_length, deterministic=True)
    fn("cardinality", 1, _f_cardinality, deterministic=True)
    fn("array_upper", 2, _f_array_upper, deterministic=True)
    fn("array_lower", 2, _f_array_lower, deterministic=True)
    fn("array_position", 2, _f_array_position, deterministic=True)
    fn("array_to_string", 2, _f_array_to_string, deterministic=True)
    fn("array_to_string", 3, _f_array_to_string, deterministic=True)
    fn("string_to_array", 2, _f_string_to_array, deterministic=True)
    fn("string_to_array", 3, _f_string_to_array, deterministic=True)
    fn("array_cat", 2, _f_array_cat, deterministic=True)
    fn("array_append", 2, _f_array_append, deterministic=True)
    fn("array_prepend", 2, _f_array_prepend, deterministic=True)
    fn("array_remove", 2, _f_array_remove, deterministic=True)
