"""Command line interface for blobsql.

Configuration is a JSON file or the BLOBSQL_STORE environment variable:

    {"store": "fs:///path/to/container", "cache": "/path/to/cache"}
    {"store": "s3://bucket?endpoint=https%3A%2F%2Fs3.example.cloud&region=eu&access_key=AK&secret_key=SK",
     "cache": "/path/to/cache"}
    {"store": "az://container?account=acct&key=<base64-key>&path_style=true&endpoint=http%3A%2F%2F127.0.0.1%3A10000"}
    {"store": "gs://bucket?access_key=GOOG...&secret_key=<hmac-secret>"}
"""

from __future__ import annotations

import argparse
import json
import os
import sys

from .backends import store_from_uri
from .engine import Container, open_container
from .reader import Reader
from .writer import WriteSession


def _load_config(args) -> tuple:
    cfg = {}
    path = args.config or os.environ.get("BLOBSQL_CONFIG")
    if path:
        with open(path, "r", encoding="utf-8") as f:
            cfg = json.load(f)
    store_uri = args.store or os.environ.get("BLOBSQL_STORE") or cfg.get("store")
    instance_mode = (getattr(args, "cmd", None) == "serve" and (
        getattr(args, "instances", None) or getattr(args, "store_root", None)
        or cfg.get("instances") or cfg.get("store_root")))
    if not store_uri:
        if instance_mode:
            return None, cfg
        sys.exit("error: no store configured (use --store, BLOBSQL_STORE, or config file)")
    cache_dir = args.cache or os.environ.get("BLOBSQL_CACHE") or cfg.get("cache")
    stores = {"default": store_from_uri(store_uri)}
    # extra storage accounts: --store-<domain> NAME=URI (repeatable) or
    # "stores": {"<domain>": "<uri>", ...} in the config file
    for extra in (getattr(args, "stores", None) or []):
        name, _, uri = extra.partition("=")
        if not uri:
            sys.exit(f"error: --store-<domain> expects NAME=URI, got {extra!r}")
        stores[name] = store_from_uri(uri)
    for name, uri in (cfg.get("stores") or {}).items():
        stores[name] = store_from_uri(uri)
    if len(stores) == 1:
        store = stores["default"]
    else:
        store = stores
    container = open_container(store, cache_dir=cache_dir)
    return container, cfg


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="blobsql")
    p.add_argument("--store", help="storage URI of the default domain (fs:// s3:// az:// gs://)")
    p.add_argument("--store-domain", dest="stores", action="append", default=[],
                   metavar="NAME=URI",
                   help="extra storage account for a named domain "
                        "(repeatable; tablespaces can be assigned to it)")
    p.add_argument("--cache", help="local block cache directory")
    p.add_argument("--config", help="JSON config file")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("create", help="create container with empty manifest")

    up = sub.add_parser("upload", help="upload a local SQLite file")
    up.add_argument("localdb")
    up.add_argument("dbname")

    dl = sub.add_parser("download", help="download a database to a local file")
    dl.add_argument("dbname")
    dl.add_argument("localdb")

    cp = sub.add_parser("copy", help="copy a database within the container")
    cp.add_argument("src")
    cp.add_argument("dst")

    rm = sub.add_parser("delete", help="delete a database")
    rm.add_argument("dbname")

    sub.add_parser("list", help="list databases")

    w = sub.add_parser("write", help="serverless write session from an SQL script")
    w.add_argument("dbname")
    w.add_argument("sqlfile")
    w.add_argument("--delta", action="store_true",
                   help="append a delta layer instead of replacing the block list")
    w.add_argument("--tables", help="comma-separated tables this write touches "
                                    "(leases only their storage accounts; enables "
                                    "concurrent writers on disjoint tablespaces)")
    w.add_argument("--consistency", choices=["eventual", "strong"],
                   default="eventual",
                   help="eventual: commit and return (default). strong: block "
                        "until the commit is visible to a fresh poll "
                        "(read-your-writes; higher latency)")
    w.add_argument("--wal", action="store_true",
                   help="Phase 2: append a WAL entry instead of committing "
                        "the manifest directly (no lease, no CAS; a "
                        "serverless applier folds it in later - see the "
                        "apply subcommand)")
    w.add_argument("--wal-self-apply", type=int, default=0, metavar="N",
                   help="with --wal: after appending, if N or more WAL "
                        "entries are pending, run one apply tick "
                        "(opportunistic self-apply; 0 = never)")

    q = sub.add_parser("query", help="run a read-only query, print rows as JSON")
    q.add_argument("dbname")
    q.add_argument("sql")
    q.add_argument("--snapshots", help="directory for materialized snapshots")
    q.add_argument("--at-version", type=int, default=None,
                   help="read the database as of this chain version (timepoint)")
    q.add_argument("--at-manifest", default=None,
                   help="read the container as of this manifest version id (timepoint)")
    q.add_argument("--no-wal-tail", dest="wal_tail", action="store_false",
                   help="do not fold pending WAL entries onto the result "
                        "(default: include them, so a fresh read sees "
                        "writes the applier has not folded in yet)")
    q.set_defaults(wal_tail=True)

    cp2 = sub.add_parser("compact", help="serverless compaction of a delta chain")
    cp2.add_argument("dbname")
    cp2.add_argument("--at-version", type=int, default=None,
                     help="compact against the chain state at this version (default: tip)")
    cp2.add_argument("--lease-ttl", type=float, default=300.0,
                     metavar="SECONDS",
                     help="compaction lease TTL (default: 300)")

    h = sub.add_parser("history", help="show the version chain of a database")
    h.add_argument("dbname")

    ed = sub.add_parser("export-delta", help="one-shot serverless Delta Lake export")
    ed.add_argument("dbname")
    ed.add_argument("--prefix", required=True, help="delta table directory (key prefix)")
    ed.add_argument("--tables", help="comma-separated table list (default: all)")
    ed.add_argument("--at-version", type=int, default=None,
                    help="pin the export to this chain version (timepoint)")
    ed.add_argument("--at-manifest", default=None,
                    help="pin the export to this manifest version id (timepoint)")
    ed.add_argument("--snapshots", help="directory for materialized snapshots")

    ea = sub.add_parser("export-delta-all", help="one-shot export of every database")
    ea.add_argument("--prefix", default="delta", help="parent prefix for all delta tables")
    ea.add_argument("--snapshots", help="directory for materialized snapshots")

    edd = sub.add_parser("export-delta-daemon",
                         help="periodic incremental delta export (serverless compaction daemon)")
    edd.add_argument("dbname")
    edd.add_argument("--prefix", required=True, help="delta table directory (key prefix)")
    edd.add_argument("--tables", help="comma-separated table list (default: all)")
    edd.add_argument("--interval", type=float, default=60.0,
                     help="seconds between incremental ticks")
    edd.add_argument("--max-ticks", type=int, default=0,
                     help="stop after N ticks (0 = run forever; each tick is "
                          "one-shot and crash-safe, so external schedulers "
                          "(cron/Lambda) can also drive single ticks)")
    edd.add_argument("--snapshots", help="directory for materialized snapshots")

    idp = sub.add_parser("import-delta",
                         help="one-shot serverless Delta Lake import (one table)")
    idp.add_argument("dbname")
    idp.add_argument("table")
    idp.add_argument("--prefix", required=True,
                     help="source delta table directory (key prefix)")
    idp.add_argument("--source", default=None,
                     help="source store URI (default: the target's own store)")
    idp.add_argument("--append", action="store_true",
                     help="append to an existing table with a matching schema")

    ap = sub.add_parser("apply",
                        help="Phase 2: serverless applier tick - fold pending "
                             "WAL entries into the manifest (one CAS commit)")
    ap.add_argument("dbname")
    ap.add_argument("--max-entries", type=int, default=1000,
                    help="fold at most N entries this tick (default: 1000)")
    ap.add_argument("--lease-ttl", type=float, default=300.0,
                    metavar="SECONDS",
                    help="applier lease TTL; bounds how long a crashed "
                         "applier blocks folding (default: 300)")

    wl = sub.add_parser("wal-list", help="list pending WAL entries (debug)")
    wl.add_argument("dbname")

    cl = sub.add_parser("cleanup", help="delete orphan and stale blocks")
    cl.add_argument("--min-age", type=float, default=3600.0)

    tc = sub.add_parser("tablespace-create",
                        help="assign tables to a tablespace on a storage account")
    tc.add_argument("name")
    tc.add_argument("account", help="storage domain name (default, or a "
                                    "--store-domain NAME)")
    tc.add_argument("tables", help="comma-separated table names")

    tl = sub.add_parser("tablespace-list", help="show tablespace assignments")

    s = sub.add_parser("serve", help="serve databases over a wire protocol "
                                     "(PostgreSQL frontend; the SQLite CLI "
                                     "and Python API are unchanged)")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=5432)
    s.add_argument("--protocol", choices=["pgwire", "mongodb"],
                   default="pgwire",
                   help="wire protocol frontend (further dialects planned)")
    s.add_argument("--auth", choices=["trust", "password", "md5", "scram"],
                   default="trust")
    s.add_argument("--user", default=None,
                   help="user name for password/md5/scram auth (default: any "
                        "user name is accepted with the shared password)")
    s.add_argument("--password", default=None,
                   help="password for password/md5/scram auth "
                        "(or BLOBSQL_SERVE_PASSWORD)")
    s.add_argument("--users", default=None,
                   help="JSON file with the ephemeral user configuration "
                        "(or BLOBSQL_SERVE_USERS, or a \"users\" key in the "
                        "config file): {\"users\": {\"alice\": {\"password\": "
                        "\"...\", \"databases\": [\"inst\"]}}}; values may "
                        "also be plain password strings or {\"verifier\": "
                        "\"SCRAM-SHA-256$...\"}")
    s.add_argument("--instances", default=None,
                   help="JSON file (or \"instances\" config key) mapping "
                        "instance names to store URIs - instance mode: each "
                        "instance is its own container; database "
                        "'instance' routes to its main database, "
                        "'instance/branch' to the branch database")
    s.add_argument("--store-root", default=None,
                   help="fs:// root URI for instance mode (or \"store_root\" "
                        "config key); instance containers are opened lazily "
                        "at <root>/<instance>")
    s.add_argument("--default-db", default="main",
                   help="blobsql database the bare instance name routes to "
                        "in instance mode (default: main)")
    s.add_argument("--snapshots", default=None,
                   help="directory for materialized read snapshots "
                        "(default: a fresh temp directory; instance mode "
                        "adds a per-instance subdirectory)")
    s.add_argument("--wal", action="store_true",
                   help="Phase 2 WAL write mode: writes append WAL entries "
                        "(no lease, no manifest CAS) instead of committing "
                        "the manifest directly; a background applier folds "
                        "them in (see --wal-apply-interval). Readers see "
                        "pending writes immediately via WAL-tail folding. "
                        "Do not run Phase 1 and WAL writers against the "
                        "same database concurrently")
    s.add_argument("--wal-apply-interval", type=float, default=2.0,
                   metavar="SECONDS",
                   help="with --wal: seconds between background applier "
                        "ticks folding pending WAL entries into the "
                        "manifest (0 = no background applier; drive ticks "
                        "with the apply subcommand or another process)")
    s.add_argument("--wal-self-apply", type=int, default=0, metavar="N",
                   help="with --wal: after appending, if N or more WAL "
                        "entries are pending, run one apply tick "
                        "(opportunistic self-apply; 0 = never)")
    s.add_argument("--wal-max-retries", type=int, default=10, metavar="N",
                   help="with --wal: internal retries of an autocommit "
                        "write that keeps losing the snapshot race against "
                        "concurrent writers (then the client gets 40001)")
    s.add_argument("--wal-sync", action="store_true",
                   help="with --wal: full-sync mode - a write returns "
                        "success only after its WAL entry is folded into "
                        "the manifest (applied ring), closing the "
                        "append-to-fold silent-loss window; costs one "
                        "fold pass of latency per commit. Do not mix sync "
                        "and async WAL writers on the same database")
    s.add_argument("--wal-sync-timeout", type=float, default=30.0,
                   metavar="SECONDS",
                   help="with --wal-sync: seconds a commit waits for its "
                        "fold before failing")
    s.add_argument("--wal-apply-lease-ttl", type=float, default=300.0,
                   metavar="SECONDS",
                   help="with --wal: lease TTL for the background applier; "
                        "bounds how long a crashed applier blocks folding "
                        "(default: 300; keep above the longest fold run)")
    s.add_argument("--lease-wait", type=float, default=60.0,
                   metavar="SECONDS",
                   help="Phase 1: seconds to wait for a contested write "
                        "lease before failing with 55P03")
    s.add_argument("--tx-lease-ttl", type=float, default=3600.0,
                   metavar="SECONDS",
                   help="Phase 1: lease TTL held by an explicit transaction "
                        "for its whole BEGIN..COMMIT span")

    args = p.parse_args(argv)
    container, _cfg = _load_config(args)

    if args.cmd == "create":
        container.create()
        print("created")
    elif args.cmd == "upload":
        container.upload_database(args.localdb, args.dbname)
        print(f"uploaded {args.dbname}")
    elif args.cmd == "download":
        container.download_database(args.dbname, args.localdb)
        print(f"downloaded {args.localdb}")
    elif args.cmd == "copy":
        container.copy_database(args.src, args.dst)
        print(f"copied {args.src} -> {args.dst}")
    elif args.cmd == "delete":
        n = len(container.delete_database(args.dbname))
        print(f"deleted {args.dbname} ({n} blocks queued for cleanup)")
    elif args.cmd == "list":
        for name in container.list_databases():
            print(name)
    elif args.cmd == "write":
        with open(args.sqlfile, "r", encoding="utf-8") as f:
            sql = f.read()
        tables = args.tables.split(",") if args.tables else None
        # In WAL mode, a concurrent writer may have appended entries since
        # our snapshot; the session detects this (WalSnapshotStale) and the
        # CLI retries the whole session (re-read SQL, re-open, re-execute).
        # IntegrityError is also retried: the working copy may include a
        # row from a concurrent writer's pending WAL entry (the snapshot
        # includes the WAL tail), so our INSERT may conflict. The retry
        # re-snapshots (which now excludes the other writer's entry if it
        # was deleted by a stale retry) and re-executes.
        from .writer import WalSnapshotStale
        import sqlite3 as _sqlite3
        max_retries = 100
        for retry in range(max_retries):
            try:
                with WriteSession(container, args.dbname, delta=args.delta,
                                  tables=tables,
                                  consistency=args.consistency,
                                  wal=args.wal,
                                  wal_self_apply_threshold=args.wal_self_apply) as session:
                    conn = session.connect()
                    conn.executescript(sql)
                    conn.commit()
                    conn.close()
                    version = session.commit()
                break
            except WalSnapshotStale:
                if retry + 1 >= max_retries:
                    sys.exit(f"error: WAL write to {args.dbname} kept going "
                             f"stale after {max_retries} retries")
                continue  # retry the whole session
            except _sqlite3.IntegrityError:
                if not args.wal:
                    raise  # Phase 1: a real constraint violation
                # WAL mode: the working copy saw a concurrent writer's
                # pending entry that included our row. Retry with a fresh
                # snapshot (the concurrent writer may have been deleted by
                # a stale retry, or the applier may have folded it in).
                if retry + 1 >= max_retries:
                    sys.exit(f"error: WAL write to {args.dbname} kept hitting "
                             f"IntegrityError after {max_retries} retries")
                continue
        mode = "delta" if args.delta else "full"
        if args.wal:
            print(f"appended {args.dbname} WAL entry (seq {session.wal_seq}, "
                  f"{mode}, provisional version {version}, "
                  f"consistency {args.consistency})")
        else:
            print(f"committed {args.dbname} ({mode}, version {version}, "
                  f"consistency {args.consistency})")
    elif args.cmd == "query":
        import tempfile
        snapdir = args.snapshots or tempfile.mkdtemp(prefix="blobsql-snap-")
        reader = Reader(container, args.dbname, snapdir)
        conn = reader.connect(at_db_version=args.at_version,
                              at_manifest_version=args.at_manifest,
                              wal_tail=args.wal_tail)
        try:
            cur = conn.execute(args.sql)
            cols = [d[0] for d in cur.description] if cur.description else []
            rows = [dict(zip(cols, row)) for row in cur.fetchall()]
            print(json.dumps(rows, indent=2, default=str))
        finally:
            conn.close()
    elif args.cmd == "compact":
        result = container.compact_database(args.dbname, at_version=args.at_version,
                                           lease_ttl=args.lease_ttl)
        print(json.dumps(result, indent=2))
    elif args.cmd == "history":
        print(json.dumps(container.history(args.dbname), indent=2))
    elif args.cmd == "export-delta":
        from .delta import DeltaExporter
        tables = args.tables.split(",") if args.tables else None
        exp = DeltaExporter(container, args.prefix, args.dbname)
        result = exp.export(tables=tables, at_version=args.at_version,
                            at_manifest_version=args.at_manifest,
                            snapshot_dir=args.snapshots)
        print(json.dumps(result, indent=2))
    elif args.cmd == "export-delta-all":
        from .delta import DeltaExporter
        results = {}
        for db in container.list_databases():
            exp = DeltaExporter(container, f"{args.prefix}/{db}", db)
            results[db] = exp.export(snapshot_dir=args.snapshots)
        print(json.dumps(results, indent=2))
    elif args.cmd == "export-delta-daemon":
        import time as _time
        from .delta import DeltaExporter
        tables = args.tables.split(",") if args.tables else None
        exp = DeltaExporter(container, args.prefix, args.dbname)
        ticks = 0
        while True:
            result = exp.tick(tables=tables, snapshot_dir=args.snapshots)
            ticks += 1
            print(json.dumps({"tick": ticks, **result}), flush=True)
            if args.max_ticks and ticks >= args.max_ticks:
                break
            _time.sleep(args.interval)
    elif args.cmd == "import-delta":
        from .delta import DeltaImporter
        src_store = store_from_uri(args.source) if args.source else None
        imp = DeltaImporter(container, args.prefix, args.dbname, args.table,
                            store=src_store)
        result = imp.import_table(append=args.append)
        print(json.dumps(result, indent=2))
    elif args.cmd == "apply":
        result = container.apply_wal(args.dbname, max_entries=args.max_entries,
                                     lease_ttl=args.lease_ttl)
        print(json.dumps(result, indent=2))
    elif args.cmd == "wal-list":
        pending = container.wal_pending(args.dbname)
        print(json.dumps(pending, indent=2, default=str))
    elif args.cmd == "cleanup":
        n = container.cleanup(min_age_seconds=args.min_age)
        print(f"deleted {n} objects")
    elif args.cmd == "tablespace-create":
        result = container.create_tablespace(
            args.name, args.tables.split(","), args.account)
        print(json.dumps(result, indent=2))
    elif args.cmd == "tablespace-list":
        out = [{"name": ts.name, "account": ts.account, "tables": ts.tables}
               for ts in container.tablespaces()]
        print(json.dumps({"domains": container.domain_names(),
                          "tablespaces": out}, indent=2))
    elif args.cmd == "serve":
        import tempfile
        import time as _time
        from .cache import BlockCache
        from .serve import (Backend, InstanceMapRouter, RootPrefixRouter,
                            Server, WalApplier)
        from .serve.pgwire import PGHandler
        from .serve.mongowire import MongoHandler

        def _load_json_map(src, key):
            """Load a JSON map from a file path or an inline config value."""
            if isinstance(src, str):
                with open(src, "r", encoding="utf-8") as f:
                    data = json.load(f)
                return data.get(key, data)
            return src

        # ephemeral user configuration (startup-injected; legacy
        # --user/--password kept for tools integration)
        users = {}
        users_src = (args.users or os.environ.get("BLOBSQL_SERVE_USERS")
                     or _cfg.get("users"))
        if users_src:
            users = dict(_load_json_map(users_src, "users"))
        password = args.password or os.environ.get("BLOBSQL_SERVE_PASSWORD")
        default_password = None
        if password:
            if args.user:
                users[args.user] = password
            else:
                default_password = password
        if args.auth != "trust" and not users and default_password is None:
            sys.exit(f"error: --auth {args.auth} requires --users, or "
                     "--user/--password (or BLOBSQL_SERVE_PASSWORD)")

        snapdir = args.snapshots or tempfile.mkdtemp(
            prefix="blobsql-serve-snap-")
        backend_kwargs = dict(
            auth=args.auth, users=users,
            default_password=default_password,
            wal=args.wal, wal_self_apply=args.wal_self_apply,
            wal_max_retries=args.wal_max_retries,
            wal_sync=args.wal_sync, wal_sync_timeout=args.wal_sync_timeout,
            lease_wait=args.lease_wait, tx_lease_ttl=args.tx_lease_ttl)
        instances_src = args.instances or _cfg.get("instances")
        store_root = args.store_root or _cfg.get("store_root")
        if container is not None and not instances_src and not store_root:
            # legacy single-container mode
            if container.cache is None:
                # readers materialize snapshots through the block cache
                container.cache = BlockCache(
                    tempfile.mkdtemp(prefix="blobsql-serve-cache-"))
            backend = Backend(container, snapdir, **backend_kwargs)
        else:
            # instance mode: each instance is its own container
            cache_root = (args.cache or _cfg.get("cache")
                          or tempfile.mkdtemp(prefix="blobsql-serve-cache-"))
            if store_root:
                router = RootPrefixRouter(store_root, cache_root,
                                          default_db=args.default_db)
            else:
                instances = {}
                for name, uri in _load_json_map(instances_src,
                                                "instances").items():
                    store = store_from_uri(uri)
                    instances[name] = open_container(
                        store, cache_dir=os.path.join(cache_root, name),
                        name=name)
                router = InstanceMapRouter(instances,
                                           default_db=args.default_db)
            backend = Backend(None, snapdir, router=router, **backend_kwargs)
        handler = {"pgwire": PGHandler, "mongodb": MongoHandler}[args.protocol]
        server = Server(backend, handler, args.host, args.port)
        port = server.start()
        applier = None
        if args.wal and args.wal_apply_interval > 0:
            applier = WalApplier(backend, interval=args.wal_apply_interval,
                                 lease_ttl=args.wal_apply_lease_ttl)
            applier.start()
        dbs = ", ".join(backend.list_databases()) or "none"
        print(f"blobsql serve: {args.protocol} on {args.host}:{port} "
              f"(auth={args.auth}, wal={'on' if args.wal else 'off'}, "
              f"databases: {dbs})", flush=True)
        try:
            while True:
                _time.sleep(3600)
        except KeyboardInterrupt:
            pass
        finally:
            server.stop()
            if applier is not None:
                applier.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
