"""ALTER TABLE emulation via table rebuild (Unity Catalog phase 2).

SQLite natively supports only RENAME TO, ADD COLUMN and DROP COLUMN.
PostgreSQL DDL that Unity Catalog's migrations issue - ALTER COLUMN TYPE,
ADD CONSTRAINT, DROP CONSTRAINT - is emulated by rewriting the stored
CREATE TABLE statement and rebuilding the table (create a copy with the
new definition, copy the rows, drop the original, rename, recreate the
explicit indexes), all on the caller's connection so the blobsql write
path commits it atomically like any other write.

Statements that are pure ADD COLUMN / RENAME fall through to SQLite's
native ALTER TABLE.

Limitations (documented in docs/unity-catalog-pgwire.md):
- ALTER COLUMN TYPE ... USING <expr> ignores the USING expression; the
  data conversion it describes (e.g. large-object reads) is not applied.
  Unity Catalog's upgrade path runs migrations on empty tables, so no
  rows are affected; adopting a populated database would need the
  conversion implemented.
- Triggers on the rebuilt table are not recreated (Unity Catalog has
  none); the rebuild cost is O(table size).
- With PRAGMA foreign_keys=ON and existing child rows referencing the
  rebuilt table, the DROP can fail on immediate FK enforcement (SQLite
  has no in-place ALTER COLUMN TYPE). blobsql connections default to
  enforcement off and Unity Catalog never enables it.
"""

from __future__ import annotations

import re

from . import (UnsupportedStatement, _split_top_level,
               _strip_leading_comments, _unquote_ident, quote_ident)
from .ddlparse import (column_def_type, create_table_elements,
                       parse_constraints)

_IDENT = r"(?:\"(?:[^\"]|\"\")*\"|[A-Za-z_][\w$]*)"

_ALTER_RE = re.compile(
    rf"(?is)^\s*ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?({_IDENT}"
    rf"(?:\s*\.\s*{_IDENT})?)\s+(.+?)\s*;?\s*$")

_ALTER_TYPE_RE = re.compile(
    rf"(?is)^\s*ALTER\s+COLUMN\s+({_IDENT})\s+(?:SET\s+DATA\s+)?TYPE\s+"
    rf"(.+?)(?:\s+USING\s+.*)?$")

_ADD_CONSTRAINT_RE = re.compile(
    rf"(?is)^\s*ADD\s+CONSTRAINT\s+({_IDENT})\s+(.+)$")

_DROP_CONSTRAINT_RE = re.compile(
    rf"(?is)^\s*DROP\s+CONSTRAINT\s+(?:IF\s+EXISTS\s+)?({_IDENT})\s*$")

_ADD_COLUMN_RE = re.compile(r"(?is)^\s*ADD\s+(?:COLUMN\s+)?(.+)$")

_CONSTRAINT_STARTERS = ("CONSTRAINT", "CHECK", "UNIQUE", "PRIMARY",
                        "FOREIGN")


def try_alter(conn, stmt: str) -> bool:
    """Execute an ALTER TABLE statement SQLite cannot run natively.

    Returns True when the statement was handled (emulated via rebuild),
    False when it should fall through to the normal execution path.
    """
    m = _ALTER_RE.match(_strip_leading_comments(stmt))
    if not m:
        return False
    parts = [p for p in re.split(r"\s*\.\s*", m.group(1)) if p]
    table = _unquote_ident(parts[-1])
    if len(parts) > 1 and _unquote_ident(parts[0]).lower() != "public":
        return False  # other schemas unsupported; fall through to error
    actions = [a.strip() for a in _split_top_level(m.group(2)) if a.strip()]
    if not actions:
        return False
    parsed = [_parse_action(a) for a in actions]
    if any(p is None for p in parsed):
        return False
    if all(p[0] == "add_column" for p in parsed):
        return False  # native SQLite handles pure ADD COLUMN
    row = conn.execute(
        "SELECT sql FROM main.sqlite_master WHERE type='table' AND name=?",
        (table,)).fetchone()
    if row is None or not row[0]:
        return False
    elements = create_table_elements(row[0])
    if not elements:
        return False
    _rebuild(conn, table, elements, parsed)
    return True


def _parse_action(action: str) -> tuple | None:
    m = _ALTER_TYPE_RE.match(action)
    if m:
        return ("alter_type", _unquote_ident(m.group(1)),
                m.group(2).strip())
    m = _DROP_CONSTRAINT_RE.match(action)
    if m:
        return ("drop_constraint", _unquote_ident(m.group(1)))
    head = action.lstrip().split(None, 1)[0].upper() if action.strip() else ""
    if head == "ADD":
        rest = action.lstrip()[3:].lstrip()
        first = rest.split(None, 1)[0].upper() if rest else ""
        if first == "CONSTRAINT":
            m = _ADD_CONSTRAINT_RE.match(action)
            if not m:
                return None
            return ("add_constraint", _unquote_ident(m.group(1)),
                    m.group(2).strip())
        if first in ("CHECK", "UNIQUE", "PRIMARY", "FOREIGN"):
            return ("add_constraint", "", rest)
        m = _ADD_COLUMN_RE.match(action)
        if m:
            return ("add_column", m.group(1).strip())
    return None


def _rebuild(conn, table: str, elements: list[str],
             actions: list[tuple]) -> None:
    new_elements = list(elements)
    for action in actions:
        kind = action[0]
        if kind == "alter_type":
            new_elements = _apply_alter_type(new_elements, action[1],
                                             action[2], table)
        elif kind == "add_constraint":
            name, def_text = action[1], action[2]
            if name:
                new_elements.append(
                    f"CONSTRAINT {quote_ident(name)} {def_text}")
            else:
                new_elements.append(def_text)
        elif kind == "drop_constraint":
            new_elements = _apply_drop_constraint(new_elements, action[1],
                                                  table)
        elif kind == "add_column":
            new_elements.append(action[1])

    quoted_table = quote_ident(table)
    tmp = f"_blobsql_alter_{table}"
    quoted_tmp = quote_ident(tmp)
    index_rows = conn.execute(
        "SELECT sql FROM main.sqlite_master WHERE type='index' "
        "AND tbl_name=? AND sql IS NOT NULL", (table,)).fetchall()
    old_cols = [r[1] for r in conn.execute(
        f"PRAGMA main.table_info({quoted_table})")]
    new_cols = []
    for element in new_elements:
        name, _type, _rest = column_def_type(element)
        if name and name.upper() not in _CONSTRAINT_STARTERS:
            new_cols.append(name)
    copy_cols = [c for c in old_cols if c in new_cols]

    # Drop-first order: the original table is never renamed, so other
    # tables' REFERENCES clauses are never rewritten (SQLite rewrites
    # them on RENAME when foreign_keys is on). The window where the
    # original name is absent runs between the DROP and the RENAME.
    # FK enforcement is off by default on blobsql connections; when a
    # client enabled it, defer enforcement around the DROP (settable
    # mid-transaction, resets at the commit). Rebuilding a referenced
    # parent that still has child rows with immediate enforcement can
    # fail at the DROP - documented limitation; Unity Catalog's upgrade
    # path runs migrations on empty tables with enforcement off.
    try:
        conn.execute("PRAGMA defer_foreign_keys=ON")
    except Exception:
        pass
    conn.execute(f"DROP TABLE IF EXISTS {quoted_tmp}")
    conn.execute(f"CREATE TABLE {quoted_tmp} (\n  "
                 + ",\n  ".join(new_elements) + "\n)")
    if copy_cols:
        cols_csv = ", ".join(quote_ident(c) for c in copy_cols)
        conn.execute(f"INSERT INTO {quoted_tmp} ({cols_csv}) "
                     f"SELECT {cols_csv} FROM {quoted_table}")
    try:
        conn.execute("PRAGMA defer_foreign_keys=ON")
    except Exception:
        pass
    conn.execute(f"DROP TABLE {quoted_table}")
    conn.execute(f"ALTER TABLE {quoted_tmp} RENAME TO {quoted_table}")
    for (sql,) in index_rows:
        conn.execute(sql)


def _apply_alter_type(elements: list[str], col: str, decl: str,
                      table: str) -> list[str]:
    for i, element in enumerate(elements):
        name, type_text, rest = column_def_type(element)
        if name.lower() != col.lower() or not type_text:
            continue
        m = re.match(rf"\s*({_IDENT})", element)
        name_token = m.group(1) if m else quote_ident(name)
        elements[i] = (name_token + " " + decl
                       + (" " + rest if rest else ""))
        return elements
    raise UnsupportedStatement(
        f'ALTER TABLE {table}: column "{col}" does not exist')


def _apply_drop_constraint(elements: list[str], name: str,
                           table: str) -> list[str]:
    ddl = (f"CREATE TABLE {quote_ident(table)} ("
           + ", ".join(elements) + ")")
    for con in parse_constraints(ddl, table):
        if con.name.lower() != name.lower():
            continue
        idx = con.element
        if con.table_level:
            del elements[idx]
        else:
            start, end = con.span
            elements[idx] = (elements[idx][:start]
                             + elements[idx][end:]).strip()
        return elements
    raise UnsupportedStatement(
        f'ALTER TABLE {table}: constraint "{name}" does not exist')
