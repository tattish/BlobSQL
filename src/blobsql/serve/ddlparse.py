"""CREATE TABLE DDL parsing and PostgreSQL constraint-name/deparse rules.

SQLite stores a table's CREATE statement verbatim in sqlite_master, so the
constraint names and CHECK clauses a PostgreSQL client expects can be
recovered from it. This module parses that stored DDL into elements
(column definitions and table constraints), finds inline (column-level)
constraints, computes the names PostgreSQL would have generated for
unnamed constraints, and renders CHECK clauses the way
pg_get_constraintdef() deparses them.

Used by serve/jdbcmeta.py (metadata answers) and serve/altersql.py
(ALTER TABLE emulation). Per docs/unity-catalog-pgwire.md these are
ephemeral-process emulations over state that lives in the blobsql
database itself; a future step could push them into the emulated catalog
tables of serve/__init__.py.
"""

from __future__ import annotations

import re

from . import _split_top_level, _unquote_ident

# A column definition's type ends at the first top-level constraint keyword.
_COLUMN_CONSTRAINT_KEYWORDS = {
    "CONSTRAINT", "PRIMARY", "NOT", "NULL", "UNIQUE", "CHECK", "DEFAULT",
    "REFERENCES", "COLLATE", "GENERATED", "AS",
}

_IDENT_RE = re.compile(r"\s*(\"(?:[^\"]|\"\")*\"|[A-Za-z_][\w$]*)")
_WORD_RE = re.compile(r"[A-Za-z_][\w$]*")


def _matching_paren(s: str, open_pos: int) -> int:
    """Position of the paren closing the one at open_pos (quote-aware)."""
    depth = 0
    i = open_pos
    in_str = False
    while i < len(s):
        ch = s[i]
        if in_str:
            if ch == "'":
                if i + 1 < len(s) and s[i + 1] == "'":
                    i += 2
                    continue
                in_str = False
        elif ch == "'":
            in_str = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def create_table_elements(ddl: str) -> list[str]:
    """The top-level elements of a CREATE TABLE statement's body.

    Each element is a column definition or a table constraint, verbatim.
    Returns [] when the statement cannot be parsed.
    """
    m = re.search(r"\(", ddl)
    if not m:
        return []
    open_pos = m.start()
    close_pos = _matching_paren(ddl, open_pos)
    if close_pos < 0:
        return []
    body = ddl[open_pos + 1:close_pos]
    return [e.strip() for e in _split_top_level(body) if e.strip()]


def split_identifier(token: str) -> tuple[str, str]:
    """Leading identifier of an element and the rest (both stripped)."""
    m = _IDENT_RE.match(token)
    if not m:
        return "", token.strip()
    return _unquote_ident(m.group(1)), token[m.end():].strip()


def _ident_list(text: str) -> tuple[list[str], str]:
    """Parse a parenthesized identifier list at the start of text.

    Returns (identifiers, rest-after-the-close-paren).
    """
    text = text.lstrip()
    if not text.startswith("("):
        return [], text
    close = _matching_paren(text, 0)
    if close < 0:
        return [], text
    inner = text[1:close]
    ids = [_unquote_ident(p.strip()) for p in _split_top_level(inner)
           if p.strip()]
    return ids, text[close + 1:]


class Constraint:
    """One constraint parsed out of a CREATE TABLE statement.

    kind: "pk" | "unique" | "fk" | "check".
    name: explicit CONSTRAINT name, or the name PostgreSQL would generate.
    columns: constrained column names (pk/unique/fk).
    ref_table / ref_columns: foreign key target (ref_columns empty when
        the REFERENCES clause names no column list).
    clause: CHECK clause text, verbatim from the DDL.
    element: index of the CREATE TABLE element holding the constraint.
    span: (start, end) of the constraint's text within that element;
        table-level constraints span their whole element.
    """

    def __init__(self, kind: str, name: str, columns: list[str],
                 element: int, span: tuple[int, int], ref_table: str = "",
                 ref_columns: list[str] | None = None, clause: str = ""):
        self.kind = kind
        self.name = name
        self.columns = columns
        self.element = element
        self.span = span
        self.ref_table = ref_table
        self.ref_columns = ref_columns or []
        self.clause = clause

    @property
    def table_level(self) -> bool:
        return self.span == (0, -1)


def _unique_name(table: str, cols: list[str]) -> str:
    """PG auto-name for an unnamed UNIQUE constraint (first column)."""
    suffix = cols[0] if cols else ""
    return f"{table}_{suffix}_key" if suffix else f"{table}_key"


def _fk_name(table: str, cols: list[str]) -> str:
    """PG auto-name for an unnamed FOREIGN KEY (first column)."""
    suffix = cols[0] if cols else ""
    return f"{table}_{suffix}_fkey" if suffix else f"{table}_fkey"


def _check_name(table: str, clause: str) -> str:
    """PG auto-name for an unnamed CHECK (first column referenced)."""
    m = _IDENT_RE.match(clause.lstrip())
    col = _unquote_ident(m.group(1)) if m else ""
    return f"{table}_{col}_check" if col else f"{table}_check"


def parse_constraints(ddl: str, table: str) -> list[Constraint]:
    """All constraints of a CREATE TABLE statement, with PG names.

    Covers table-level constraints and inline (column-level) ones.
    Unnamed constraints get the names PostgreSQL generates:
    <table>_pkey, <table>_<col>_key, <table>_<col>_fkey (first column),
    <table>_<col>_check (first column referenced).
    """
    out: list[Constraint] = []
    for idx, element in enumerate(create_table_elements(ddl)):
        head, rest = split_identifier(element)
        head_upper = head.upper()
        if head_upper in ("CONSTRAINT", "PRIMARY", "UNIQUE", "FOREIGN",
                          "CHECK"):
            c = _table_level_constraint(element, idx, head, rest, table)
            if c is not None:
                out.append(c)
        else:
            col_name, _type, after = column_def_type(element)
            if after:
                base = element.rfind(after)
                out.extend(_inline_constraints(after, idx, col_name,
                                               max(base, 0), table))
    return out


def _table_level_constraint(element: str, idx: int, head: str, rest: str,
                            table: str) -> Constraint | None:
    """Parse a table-level constraint element (span = whole element)."""
    span = (0, -1)  # sentinel: the whole element
    explicit_name = ""
    head_upper = head.upper()
    if head_upper == "CONSTRAINT":
        explicit_name, rest = split_identifier(rest)
        head, rest = split_identifier(rest)
        head_upper = head.upper()
    if head_upper == "PRIMARY" and rest.upper().lstrip().startswith("KEY"):
        cols, _ = _ident_list(rest.lstrip()[3:])
        return Constraint("pk", explicit_name or f"{table}_pkey", cols,
                          idx, span)
    if head_upper == "UNIQUE":
        cols, _ = _ident_list(rest)
        return Constraint("unique", explicit_name or _unique_name(table, cols),
                          cols, idx, span)
    if head_upper == "FOREIGN":
        m = re.match(r"(?is)\s*KEY\b", rest)
        if not m:
            return None
        cols, after = _ident_list(rest[m.end():])
        ref_table, ref_cols = "", []
        rm = re.match(r"(?is)\s*REFERENCES\s+", after)
        if rm:
            ref_table, after2 = split_identifier(after[rm.end():])
            ref_cols, _ = _ident_list(after2)
        return Constraint("fk", explicit_name or _fk_name(table, cols), cols,
                          idx, span, ref_table, ref_cols)
    if head_upper == "CHECK":
        m = re.match(r"\s*\(", rest)
        if not m:
            return None
        open_pos = rest.index("(", m.start())
        close = _matching_paren(rest, open_pos)
        clause = rest[open_pos + 1:close if close >= 0 else len(rest)]
        return Constraint("check",
                          explicit_name or _check_name(table, clause), [],
                          idx, span, clause=clause)
    return None


def _inline_constraints(text: str, idx: int, col_name: str, base: int,
                        table: str) -> list[Constraint]:
    """Scan a column definition's after-type text for inline constraints.

    text is the element text after the column name and type; base is its
    offset within the element, added to every returned span.
    """
    out: list[Constraint] = []
    i = 0
    n = len(text)
    pending_name = ""
    while i < n:
        m = _WORD_RE.match(text, i)
        if not m:
            i += 1
            continue
        word = m.group(0).upper()
        end = m.end()
        if word == "CONSTRAINT":
            m2 = _IDENT_RE.match(text, end)
            if m2:
                pending_name = _unquote_ident(m2.group(1))
                i = m2.end()
            else:
                i = end
            continue
        if word == "CHECK":
            open_pos = text.find("(", end)
            if open_pos < 0:
                i = end
                continue
            close = _matching_paren(text, open_pos)
            if close < 0:
                i = end
                continue
            clause = text[open_pos + 1:close]
            name = pending_name or _check_name(table, clause)
            out.append(Constraint("check", name, [col_name], idx,
                                  (base + i, base + close + 1),
                                  clause=clause))
            pending_name = ""
            i = close + 1
            continue
        if word == "PRIMARY":
            m2 = _WORD_RE.match(text, end)
            if m2 and m2.group(0).upper() == "KEY":
                name = pending_name or f"{table}_pkey"
                out.append(Constraint("pk", name, [col_name], idx,
                                      (base + i, base + m2.end())))
                pending_name = ""
                i = m2.end()
                continue
            i = end
            continue
        if word == "UNIQUE":
            name = pending_name or _unique_name(table, [col_name])
            out.append(Constraint("unique", name, [col_name], idx,
                                  (base + i, base + end)))
            pending_name = ""
            i = end
            continue
        if word == "REFERENCES":
            m2 = _IDENT_RE.match(text, end)
            if not m2:
                i = end
                continue
            ref_table = _unquote_ident(m2.group(1))
            k = m2.end()
            while k < len(text) and text[k].isspace():
                k += 1
            ref_cols: list[str] = []
            if k < len(text) and text[k] == "(":
                close = _matching_paren(text, k)
                if close >= 0:
                    ref_cols = [_unquote_ident(p.strip())
                                for p in _split_top_level(text[k + 1:close])
                                if p.strip()]
                    k = close + 1
            name = pending_name or _fk_name(table, [col_name])
            out.append(Constraint("fk", name, [col_name], idx,
                                  (base + i, base + k),
                                  ref_table, ref_cols))
            pending_name = ""
            i = k
            continue
        if word == "NULL":
            # Standalone NULL (nullable column): no operand.
            i = end
            continue
        if word in ("NOT", "DEFAULT", "COLLATE", "GENERATED", "AS"):
            # Skip the keyword and its operand (a word, a quoted literal,
            # or a parenthesized expression).
            i = _skip_operand(text, end)
            continue
        i = end
    return out


def _skip_operand(text: str, pos: int) -> int:
    """Position after the operand following the keyword ending at pos."""
    m = re.match(r"\s*", text[pos:])
    i = pos + m.end()
    if i >= len(text):
        return i
    if text[i] == "(":
        close = _matching_paren(text, i)
        return close + 1 if close >= 0 else len(text)
    if text[i] == "'":
        j = i + 1
        while j < len(text):
            if text[j] == "'":
                if j + 1 < len(text) and text[j + 1] == "'":
                    j += 2
                    continue
                return j + 1
            j += 1
        return len(text)
    m = _WORD_RE.match(text, i)
    return m.end() if m else i + 1


def column_def_type(element: str) -> tuple[str, str, str]:
    """Split a column definition into (name, type text, rest).

    The type text is everything between the column name and the first
    top-level constraint keyword; rest is that keyword onward.
    """
    name, rest = split_identifier(element)
    tokens = re.split(r"(\s+)", rest)
    type_parts: list[str] = []
    depth = 0
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        stripped = tok.strip()
        if depth == 0 and stripped.upper() in _COLUMN_CONSTRAINT_KEYWORDS:
            break
        depth += stripped.count("(") - stripped.count(")")
        type_parts.append(tok)
        i += 1
    type_text = "".join(type_parts).strip()
    rest_text = "".join(tokens[i:]).strip()
    return name, type_text, rest_text


# -- CHECK clause deparse (pg_get_constraintdef rendering) ---------------------
#
# PostgreSQL stores a parsed expression and deparses it; the text differs
# from the DDL as written. Only the shapes Unity Catalog's migrations use
# are rendered exactly; anything else falls back to the clause verbatim in
# parens (documented gap in docs/unity-catalog-pgwire.md).

_BETWEEN_RE = re.compile(
    r"(?is)^\s*(\"[^\"]+\"|[A-Za-z_][\w$]*)\s+BETWEEN\s+(.+?)\s+AND\s+(.+?)\s*$")
_IN_RE = re.compile(
    r"(?is)^\s*(\"[^\"]+\"|[A-Za-z_][\w$]*)\s+IN\s*\((.*)\)\s*$")


def deparse_check(clause: str, col_typname: str = "") -> str:
    """Render a CHECK clause as pg_get_constraintdef() would deparse it.

    col_typname is the pg typname of the column the clause constrains
    (used for the cast rendering of IN lists on varchar columns).
    Returns the deparsed expression WITHOUT the outer "CHECK (...)" wrap.
    """
    text = clause.strip()
    m = _BETWEEN_RE.match(text)
    if m:
        col = _unquote_ident(m.group(1))
        lo, hi = m.group(2).strip(), m.group(3).strip()
        return f"(({col} >= {lo}) AND ({col} <= {hi}))"
    m = _IN_RE.match(text)
    if m:
        col = _unquote_ident(m.group(1))
        items = [p.strip() for p in _split_top_level(m.group(2)) if p.strip()]
        varchar = col_typname in ("varchar", "text", "bpchar")
        if len(items) == 1:
            if varchar:
                return f"(({col})::text = {items[0]}::text)"
            return f"(({col}) = {items[0]})"
        if varchar:
            arr = ", ".join(f"{it}::character varying" for it in items)
            return f"(({col})::text = ANY ((ARRAY[{arr}])::text[]))"
        arr = ", ".join(items)
        return f"(({col}) = ANY (ARRAY[{arr}]))"
    return f"({text})"


def constraintdef(clause: str, col_typname: str = "") -> str:
    """Full pg_get_constraintdef() output for a CHECK clause."""
    return f"CHECK ({deparse_check(clause, col_typname)})"
