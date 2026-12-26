"""Table-to-tablespace placement for multi-account containers.

A container may be backed by several storage accounts (possibly of different
types - S3, Azure, GCS, local) at the same time. Tablespaces are named
groups of tables; each tablespace is assigned to one storage account, and a
table's blocks are routed to its tablespace's account. This gives
table-partition-to-tablespace semantics over physical block storage: the
unit of placement is the 4 MiB block, but a block belongs to exactly one
tablespace, determined by the SQLite pages it contains.

Placement is derived from SQLite's own page ownership, via the dbstat
virtual table (available in stock CPython builds since SQLite 3.7.9 with
SQLITE_ENABLE_DBSTAT_VTAB):

* every page reported by dbstat belongs to a table or index name
  (interior/leaf/overflow pages all report their owning object);
* pages reported for a table name plus that table's indexes are the table's
  footprint;
* pages NOT reported by dbstat (freelist pages) and page 1 (sqlite_schema)
  belong to the "default" domain - every account must hold the schema page
  and the shared pages, so the database header and schema are readable
  everywhere and new objects can be created without coordinating accounts.

A page can hold records of several tables (small pages, mixed b-tree
leaves are not a thing in SQLite - a b-tree leaf page belongs to exactly one
b-tree - but a block of 4 MiB = 1024 pages can straddle tables). Placement
therefore works on page spans: the footprint of a tablespace is the set of
page ranges its tables occupy, merged into spans, and a block's domain is
decided by which span owns the MAJORITY of its pages (ties and
ambiguous blocks go to "default", which every account holds). Because a
tablespace's pages are allocated contiguously in practice, blocks rarely
straddle tablespaces; the majority rule plus the default-domain fallback
keeps every block accounted for exactly once.

Writers that only touch tables inside their tablespaces never modify
another tablespace's blocks (SQLite only writes pages of the objects it
modifies, plus schema/free pages, plus whatever page 1 writes). A
domain-checked delta commit verifies this at commit time: blocks claimed
for foreign domains are rejected.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field

DEFAULT_DOMAIN = "default"


class PlacementError(Exception):
    pass


@dataclass
class Tablespace:
    name: str
    tables: list[str] = field(default_factory=list)
    account: str = "default"   # account index/name the tablespace lives on


def _schema_objects(conn: sqlite3.Connection) -> dict[str, list[str]]:
    """Map table name -> [itself + its indexes] from sqlite_schema."""
    rows = conn.execute(
        "SELECT type, name, tbl_name FROM sqlite_schema").fetchall()
    indexes: dict[str, list[str]] = {}
    tables: set[str] = set()
    for typ, name, tbl_name in rows:
        if typ == "table":
            tables.add(name)
        elif typ == "index":
            indexes.setdefault(tbl_name, []).append(name)
    return {t: [t] + indexes.get(t, []) for t in tables}


def table_footprints(conn: sqlite3.Connection) -> dict[str, set[int]]:
    """Map table name -> set of page numbers it occupies (incl. indexes and
    overflow pages), from dbstat."""
    objects = _schema_objects(conn)
    pages: dict[str, set[int]] = {t: set() for t in objects}
    try:
        rows = conn.execute(
            "SELECT name, pageno FROM dbstat").fetchall()
    except sqlite3.OperationalError as e:
        raise PlacementError(f"dbstat unavailable: {e}") from e
    for name, pageno in rows:
        if name == "sqlite_schema":
            continue  # schema page(s) are shared (default domain)
        for table, objs in objects.items():
            if name in objs:
                pages[table].add(pageno)
                break
    return pages


def pages_to_spans(pages: set[int]) -> list[tuple[int, int]]:
    """Merge a set of page numbers into sorted, inclusive [start, end] spans."""
    spans: list[tuple[int, int]] = []
    for p in sorted(pages):
        if spans and p == spans[-1][1] + 1:
            spans[-1] = (spans[-1][0], p)
        else:
            spans.append((p, p))
    return spans


@dataclass
class BlockMap:
    """block index -> domain name, for one database image."""

    blocksize: int
    page_size: int
    domain_of_block: list[str]

    def domain_of(self, block_index: int) -> str:
        return self.domain_of_block[block_index]


def build_block_map(conn: sqlite3.Connection, tablespaces: list[Tablespace],
                    blocksize: int) -> BlockMap:
    """Compute block -> domain for a database image.

    Pages per block = blocksize / page_size. A block's domain is the
    tablespace owning the majority of its pages; ties, pages no tablespace
    owns (freelist), and page 1 (schema) map to DEFAULT_DOMAIN. Blocks past
    the last reported page (fresh pages not yet in dbstat - cannot happen
    for a committed image, but be safe) map to DEFAULT_DOMAIN.
    """
    page_size = conn.execute("PRAGMA page_size").fetchone()[0]
    if blocksize % page_size != 0:
        raise PlacementError(
            f"blocksize {blocksize} is not a multiple of page_size {page_size}")
    pages_per_block = blocksize // page_size
    page_count = conn.execute("PRAGMA page_count").fetchone()[0]
    footprints = table_footprints(conn)

    # domain -> pages
    domain_pages: dict[str, set[int]] = {DEFAULT_DOMAIN: {1}}
    for ts in tablespaces:
        if ts.name == DEFAULT_DOMAIN:
            raise PlacementError("'default' is a reserved tablespace name")
        s: set[int] = set()
        for table in ts.tables:
            s |= footprints.get(table, set())
        domain_pages[ts.name] = s

    # page -> domain (first writer wins; domains are disjoint by construction
    # since each page belongs to exactly one table)
    page_domain: dict[int, str] = {}
    for domain, pages in domain_pages.items():
        for p in pages:
            page_domain.setdefault(p, domain)

    nblocks = (page_count * page_size + blocksize - 1) // blocksize
    domain_of_block: list[str] = []
    for b in range(nblocks):
        lo = b * pages_per_block + 1
        hi = lo + pages_per_block - 1
        counts: dict[str, int] = {}
        for p in range(lo, min(hi, page_count) + 1):
            d = page_domain.get(p, DEFAULT_DOMAIN)
            counts[d] = counts.get(d, 0) + 1
        if not counts:
            domain_of_block.append(DEFAULT_DOMAIN)
            continue
        # majority, ties broken toward DEFAULT_DOMAIN (every account holds it)
        best = max(counts.values())
        winners = sorted(d for d, c in counts.items() if c == best)
        domain_of_block.append(
            DEFAULT_DOMAIN if DEFAULT_DOMAIN in winners else winners[0])
    return BlockMap(blocksize=blocksize, page_size=page_size,
                    domain_of_block=domain_of_block)


def tablespace_of_table(tablespaces: list[Tablespace], table: str) -> str | None:
    for ts in tablespaces:
        if table in ts.tables:
            return ts.name
    return None


def account_of_tablespace(tablespaces: list[Tablespace], ts_name: str) -> str:
    for ts in tablespaces:
        if ts.name == ts_name:
            return ts.account
    return "default"


def domains_touched(block_map: BlockMap, old_blockids: list[bytes],
                    new_blockids: list[bytes]) -> set[str]:
    """Domains whose blocks changed between two images.

    Compared by content hash (md5 prefix), so an unchanged block in a
    tablespace's span does not count as touched even if its random-suffixed
    id differs.
    """
    touched: set[str] = set()
    for i, (old, new) in enumerate(zip(old_blockids, new_blockids)):
        if old[:16] != new[:16]:
            touched.add(block_map.domain_of(i))
    if len(old_blockids) != len(new_blockids):
        for i in range(min(len(old_blockids), len(new_blockids)),
                       max(len(old_blockids), len(new_blockids))):
            touched.add(block_map.domain_of(i))
    return touched
