"""Serverless, incremental Delta Lake export ("compaction daemon", Spark side).

A Delta Lake table is a directory of:

    _delta_log/00000000000000000000.json   transaction log (atomic commits)
    part-<...>.parquet                     data files (immutable, content-addressed)

Our exporter is designed to run as a serverless compaction daemon: each
invocation (tick) is a one-shot, idempotent, crash-safe job:

    tick():
        1. read _delta_log (latest version) or bootstrap version 0
        2. read the container manifest; pick the export timepoint:
           the latest committed database version newer than the one the log
           already covers (incremental), or an explicitly requested
           at_version / at_manifest_version (one-shot point-in-time export)
        3. for each table: write a part file (content-addressed key), then
           append ONE log commit atomically (create-if-absent, zero-padded
           zero-conflict file names) containing all table adds
        4. done. No locks, no leases, no long-lived state.

Concurrency: two daemons racing the same tick both write the same
content-addressed part files (idempotent), and exactly one wins the
create-if-absent log commit; the loser's log file becomes an orphan
(harmless; list() ignores it). Idempotency: re-running a tick at an already
exported timepoint is a no-op.

Only stdlib + our own parquet.py; no Spark, no pyarrow.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import time
import uuid
from dataclasses import dataclass

from .backends import BlobStore, NotFound, PreconditionFailed
from .engine import Container
from .manifest import Manifest
from .parquet import ParquetColumn, read_parquet, write_parquet
from .reader import Reader
from .writer import WriteSession

LOG_DIR = "_delta_log"
SCHEMA_SPARK = {
    "INTEGER": "integer", "INT": "integer", "BIGINT": "long", "SMALLINT": "integer",
    "TINYINT": "integer", "REAL": "double", "FLOAT": "double", "DOUBLE": "double",
    "TEXT": "string", "VARCHAR": "string", "CHAR": "string", "CLOB": "string",
    "BOOLEAN": "boolean", "BOOL": "boolean", "BLOB": "binary", "BINARY": "binary",
}


def _log_key(version: int) -> str:
    return f"{LOG_DIR}/{version:020d}.json"


def _spark_type(sqlite_type: str) -> str:
    t = (sqlite_type or "").upper()
    for k, v in SCHEMA_SPARK.items():
        if t.startswith(k) or k in t:
            return v
    return "string"


def _base_type(sqlite_type: str) -> str:
    return (sqlite_type or "").strip().upper()


@dataclass
class DeltaTable:
    name: str
    columns: list[tuple[str, str]]  # (name, spark_type)


def _read_schema(conn: sqlite3.Connection, table: str) -> list[tuple[str, str]]:
    cols = []
    for cid, name, ctype, notnull, dflt, pk in conn.execute(f'PRAGMA table_info("{table}")'):
        cols.append((name, _spark_type(ctype)))
    return cols


def _list_user_tables(conn: sqlite3.Connection) -> list[str]:
    return [r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' "
        "AND name NOT LIKE 'sqlite_%' ORDER BY name")]


class DeltaExporter:
    def __init__(self, container: Container, prefix: str, db_name: str,
                 store: BlobStore | None = None, codec: str = "gzip"):
        """prefix: directory (object key prefix) of the Delta table, e.g.
        "delta/app.db" inside the same bucket as the container."""
        self.container = container
        self.prefix = prefix.strip("/")
        self.db_name = db_name
        self.store = store or container.store
        self.codec = codec

    # -- delta log -----------------------------------------------------------

    def _read_log(self) -> tuple[int, list[dict]]:
        """Return (latest_version, actions). Version -1 = empty table."""
        return _read_log_actions(self.store, self.prefix)

    def _exported_timepoint(self, actions: list[dict]) -> int | None:
        """The database chain version this log already covers."""
        for a in actions:
            if "metaData" in a and a["metaData"].get("exportVersion") is not None:
                return a["metaData"]["exportVersion"]
        return None

    def _active_files(self, actions: list[dict]) -> set[str]:
        return set(_active_add_paths(actions))

    # -- export --------------------------------------------------------------

    def export(self, tables: list[str] | None = None,
               at_version: int | None = None,
               at_manifest_version: str | None = None,
               snapshot_dir: str | None = None) -> dict:
        """One serverless export tick.

        Incremental by default: exports the newest committed chain version
        newer than the one the log already covers. Pass at_version /
        at_manifest_version for a pinned one-shot export.
        """
        latest_log, actions = self._read_log()
        covered = self._exported_timepoint(actions)
        manifest = (self.container.poll_at(at_manifest_version)
                    if at_manifest_version else self.container.manifest())
        entries = manifest.entries(self.db_name)
        if not entries:
            raise KeyError(f"no such database: {self.db_name}")
        if at_version is not None:
            target = next((e for e in entries if e.version == at_version), None)
            if target is None:
                raise KeyError(f"no version {at_version} of {self.db_name!r}")
        else:
            if covered is not None:
                newer = [e for e in entries if e.version > covered]
                if not newer:
                    return {"exported": False, "reason": "up to date",
                            "log_version": latest_log, "db_version": covered}
                target = newer[-1]
            else:
                target = entries[-1]

        if snapshot_dir is None:
            import tempfile
            snapshot_dir = tempfile.mkdtemp(prefix="blobsql-export-")
        reader = Reader(self.container, self.db_name, snapshot_dir)
        conn = reader.connect(at_db_version=target.version,
                              at_manifest_version=at_manifest_version)
        try:
            table_names = tables if tables is not None else _list_user_tables(conn)
            new_actions = []
            part_paths = []
            for table in table_names:
                schema = _read_schema(conn, table)
                parquet_cols = [ParquetColumn(n, t) for n, t in schema]
                rows = [tuple(r) for r in conn.execute(
                    f'SELECT {", ".join(chr(34)+n+chr(34) for n, _ in schema)} FROM "{table}"')]
                data = write_parquet(parquet_cols, rows, codec=self.codec)
                import hashlib
                digest = hashlib.sha256(data).hexdigest()
                part_name = f"part-{digest[:32]}-{uuid.uuid4().hex[:8]}.parquet"
                part_path = f"{self.prefix}/{part_name}"
                # content-addressed + create-if-absent: idempotent and
                # race-safe between concurrent daemons
                try:
                    self.store.put(part_path, data, if_none_match=True)
                except PreconditionFailed:
                    pass  # identical content already present
                part_paths.append(part_name)
                new_actions.append({
                    "add": {
                        "path": part_name,
                        "partitionValues": {},
                        "size": len(data),
                        "modificationTime": int(time.time() * 1000),
                        "dataChange": True,
                        "stats": json.dumps({
                            "numRecords": len(rows),
                            "minValues": {},
                            "maxValues": {},
                            "nullCount": {},
                        }),
                    }
                })
            # log commit: metadata action records the exported timepoint
            metadata_action = {
                "metaData": {
                    "id": uuid.uuid4().hex,
                    "format": {"provider": "parquet", "options": {}},
                    "schemaString": json.dumps({
                        "type": "struct",
                        "fields": [
                            {"name": n, "type": t, "nullable": True, "metadata": {}}
                            for tname in table_names
                            for n, t in _read_schema(conn, tname)
                        ],
                    }),
                    "partitionColumns": [],
                    "configuration": {},
                    "createdTime": int(time.time() * 1000),
                    "exportVersion": target.version,
                    "exportManifestVersion": manifest.version_id,
                    "exportTables": table_names,
                }
            }
            commit = [metadata_action] + new_actions
            body = "\n".join(json.dumps(a) for a in commit) + "\n"
            new_version = latest_log + 1
            try:
                self.store.put(_log_key_at(self.prefix, new_version),
                               body.encode("utf-8"), if_none_match=True)
            except PreconditionFailed:
                # another daemon won this tick; its commit is equivalent
                return {"exported": False, "reason": "concurrent commit lost",
                        "log_version": new_version, "db_version": target.version}
            return {"exported": True, "log_version": new_version,
                    "db_version": target.version,
                    "tables": {t: p for t, p in zip(table_names, part_paths)},
                    "parts": len(part_paths)}
        finally:
            conn.close()

    def tick(self, tables: list[str] | None = None,
             snapshot_dir: str | None = None) -> dict:
        """Daemon tick: incremental export of everything new since last tick."""
        return self.export(tables=tables, snapshot_dir=snapshot_dir)


def _log_key_at(prefix: str, version: int) -> str:
    return f"{prefix.strip('/')}/{LOG_DIR}/{version:020d}.json"


def _read_log_by_version(store: BlobStore, prefix: str) -> list[tuple[int, list[dict]]]:
    """[(version, actions)] for every log file present, ascending."""
    prefix = prefix.strip("/")
    versions: list[int] = []
    for info in store.list(prefix=f"{prefix}/{LOG_DIR}/"):
        m = re.fullmatch(r"(\d{20})\.json", os.path.basename(info.key))
        if m:
            versions.append(int(m.group(1)))
    out: list[tuple[int, list[dict]]] = []
    for version in sorted(versions):
        try:
            data, _ = store.get(_log_key_at(prefix, version))
        except NotFound:
            continue
        actions = [json.loads(line) for line in
                   data.decode("utf-8").splitlines() if line.strip()]
        out.append((version, actions))
    return out


def _read_log_actions(store: BlobStore, prefix: str) -> tuple[int, list[dict]]:
    """Read a Delta log: (latest_version, actions). Version -1 = empty."""
    by_version = _read_log_by_version(store, prefix)
    if not by_version:
        return -1, []
    return (by_version[-1][0],
            [a for _v, acts in by_version for a in acts])


def _active_add_paths(actions: list[dict]) -> list[str]:
    """Sorted paths of the currently active add files."""
    active: set[str] = set()
    for a in actions:
        if "add" in a:
            active.add(a["add"]["path"])
        if "remove" in a:
            active.discard(a["remove"]["path"])
    return sorted(active)


def read_delta_table(store: BlobStore, prefix: str) -> tuple[list[dict], list[dict]]:
    """Read a Delta table: (log_actions, active_add_actions). Test/debug helper."""
    exp = DeltaExporter.__new__(DeltaExporter)
    exp.store = store
    exp.prefix = prefix.strip("/")
    latest, actions = exp._read_log()
    active = []
    for a in actions:
        if "add" in a:
            active.append(a["add"])
    return actions, active


# Reverse of SCHEMA_SPARK for import: delta/Spark type -> SQLite declared
# type. date/timestamp have no native SQLite type and are stored as ISO
# text (the exporter never produces them; real Spark tables may).
SPARK_SQL = {
    "integer": "INTEGER", "long": "BIGINT", "smallint": "SMALLINT",
    "tinyint": "TINYINT", "double": "REAL", "float": "REAL",
    "boolean": "BOOLEAN", "string": "TEXT", "binary": "BLOB",
    "date": "TEXT", "timestamp": "TEXT",
}


def _q(name: str) -> str:
    """Quote a SQLite identifier."""
    return '"' + name.replace('"', '""') + '"'


class DeltaImporter:
    """One-shot, serverless Delta Lake import of ONE table.

    Mirrors DeltaExporter: reads the delta log at `prefix` (in `store`,
    default the container's own store), resolves the active snapshot,
    decodes each active Parquet part file and inserts the rows into ONE
    WriteSession on the target database - one lease held for the whole
    load (fencing: other writers on this database wait; readers are
    never blocked and see the load atomically at commit), one manifest
    CAS commit at the end. A failure mid-load aborts the session:
    nothing is committed.

    Contract: `prefix` must be a SINGLE-table delta directory (the
    standard Delta layout, and what DeltaExporter produces with
    --tables <one>). Multi-table exporter output is refused with a
    clear error. Full load only in v1 (no watermark/incremental); use
    append=True to add rows to an existing table with a matching schema.

    File selection semantics differ by log style, and both are handled:
    - Standard Delta logs (Spark etc.): the current state is the active
      set - all adds minus removes across every version.
    - blobsql exporter logs (metaData carries exportVersion): each log
      commit is a FULL generation snapshot and generations accumulate
      append-only (see DeltaExporter), so the current state is the
      NEWEST log version's adds only - importing all active files would
      duplicate rows.
    """

    def __init__(self, container: Container, prefix: str, db_name: str,
                 table: str, store: BlobStore | None = None):
        self.container = container
        self.prefix = prefix.strip("/")
        self.db_name = db_name
        self.table = table
        self.store = store or container.store

    def _schema(self, actions: list[dict]) -> list[tuple[str, str]]:
        """(name, sqlite decl) pairs from the log's metaData schemaString."""
        meta = None
        for a in actions:
            if "metaData" in a:
                meta = a["metaData"]
        if meta is None:
            raise ValueError(
                f"no metaData action in delta log at {self.prefix!r}")
        export_tables = meta.get("exportTables")
        if export_tables and len(export_tables) > 1:
            raise ValueError(
                f"delta table at {self.prefix!r} is a multi-table export "
                f"({export_tables}); re-export with --tables <name> or "
                f"import from a single-table delta directory")
        schema = json.loads(meta["schemaString"])
        cols: list[tuple[str, str]] = []
        for f in schema.get("fields", []):
            decl = SPARK_SQL.get(f["type"])
            if decl is None:
                raise ValueError(
                    f"unsupported delta type {f['type']!r} for column "
                    f"{f['name']!r}")
            cols.append((f["name"], decl))
        if not cols:
            raise ValueError("delta schema has no fields")
        return cols

    def import_table(self, append: bool = False, chunk: int = 5000) -> dict:
        """Import the current table state; returns stats."""
        by_version = _read_log_by_version(self.store, self.prefix)
        if not by_version:
            raise KeyError(f"no delta log at prefix {self.prefix!r}")
        latest, latest_actions = by_version[-1]
        actions = [a for _v, acts in by_version for a in acts]
        cols = self._schema(actions)
        names = [n for n, _ in cols]
        # File selection: newest generation for blobsql exporter logs
        # (full-snapshot generations), standard active set otherwise.
        is_blobsql_export = any(
            "exportVersion" in (a.get("metaData") or {}) for a in actions)
        if is_blobsql_export:
            files = sorted(a["add"]["path"] for a in latest_actions
                           if "add" in a)
        else:
            files = _active_add_paths(actions)
        insert_sql = (
            f"INSERT INTO {_q(self.table)} "
            f"({', '.join(_q(n) for n in names)}) "
            f"VALUES ({', '.join(['?'] * len(names))})")
        rows_total = 0
        with WriteSession(self.container, self.db_name,
                          owner="delta-import") as session:
            conn = session.connect()
            try:
                exists = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' "
                    "AND name=?", (self.table,)).fetchone()
                if exists:
                    if not append:
                        raise ValueError(
                            f"table {self.table!r} already exists; pass "
                            f"append=True to append rows")
                    have = [r[1] for r in conn.execute(
                        f"PRAGMA table_info({_q(self.table)})")]
                    if have != names:
                        raise ValueError(
                            f"table {self.table!r} columns {have} do not "
                            f"match the delta schema {names}")
                else:
                    decls = ", ".join(f"{_q(n)} {d}" for n, d in cols)
                    conn.execute(
                        f"CREATE TABLE {_q(self.table)} ({decls})")
                for path in files:
                    data, _ = self.store.get(f"{self.prefix}/{path}")
                    pcols, rows = read_parquet(data)
                    pnames = [c.name for c in pcols]
                    if pnames != names:
                        raise ValueError(
                            f"part file {path!r} columns {pnames} do not "
                            f"match the delta schema {names}")
                    for i in range(0, len(rows), chunk):
                        conn.executemany(insert_sql, rows[i:i + chunk])
                    rows_total += len(rows)
                conn.commit()
            finally:
                conn.close()
            session.commit()
        return {"imported": True, "table": self.table, "db": self.db_name,
                "rows": rows_total, "files": len(files),
                "log_version": latest}
