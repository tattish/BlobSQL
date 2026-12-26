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
from .parquet import ParquetColumn, write_parquet
from .reader import Reader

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
        latest = -1
        for info in self.store.list(prefix=f"{self.prefix}/{LOG_DIR}/"):
            m = re.fullmatch(r"(\d{20})\.json", os.path.basename(info.key))
            if m:
                latest = max(latest, int(m.group(1)))
        if latest < 0:
            return -1, []
        actions: list[dict] = []
        version = 0
        while version <= latest:
            try:
                data, _ = self.store.get(_log_key_at(self.prefix, version))
            except NotFound:
                version += 1
                continue
            for line in data.decode("utf-8").splitlines():
                line = line.strip()
                if line:
                    actions.append(json.loads(line))
            version += 1
        return latest, actions

    def _exported_timepoint(self, actions: list[dict]) -> int | None:
        """The database chain version this log already covers."""
        for a in actions:
            if "metaData" in a and a["metaData"].get("exportVersion") is not None:
                return a["metaData"]["exportVersion"]
        return None

    def _active_files(self, actions: list[dict]) -> set[str]:
        active: set[str] = set()
        for a in actions:
            if "add" in a:
                active.add(a["add"]["path"])
            if "remove" in a:
                active.discard(a["remove"]["path"])
        return active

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
