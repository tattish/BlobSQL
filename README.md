# blobsql

A multiprotocol database engine on cloud object storage, based on the
Cloud Backed SQLite (CBS) format. Three dialects against the same store:
the SQLite CLI and Python API, the PostgreSQL wire protocol, and the
MongoDB wire protocol (both served by `blobsql serve`), with hosted
instances and copy-on-write database branching.
Storage backends: any S3-compatible endpoint (Hetzner, OVHcloud,
Scaleway, Exoscale, ...), Azure Blob Storage, Google Cloud Storage, or a
local directory for development. All backends are stdlib-only Python with
their own wire-format signers; changing provider is a configuration change
only.

## Design

**Writes are serverless.** A writer is an ephemeral process (e.g. a function
invocation): it takes a lease, writes to a local SQLite file, uploads changed
blocks, commits the manifest with an ETag compare-and-swap, and releases the
lease. No daemon, no long-lived server.

**Reads are cached infinitely.** Blocks are immutable and content-addressed
(block id = MD5 of contents + random suffix). Readers store every fetched
block in a local content-addressed cache that never expires and is safe to
share across processes. Once a block is cached, it is never fetched again,
so steady-state reads are local-disk reads.

**Storage format** follows CBS (`manifest.bcv` binary format v4 plus
`<blockid>.bcv` block files), so a container written here is readable by the
upstream `blockcachevfs` tooling and vice versa.

**Manifest commit is atomic** via `If-Match: <etag>` on the manifest PUT. A
commit either lands entirely or not at all; losers of the CAS race retry
after re-polling.

### Storage backends

One `BlobStore` interface, four implementations (`blobsql/backends.py`):

* `fs://` - local directory (dev/tests; emulates write-only multiversion).
* `s3://` - any S3-compatible endpoint, own SigV4 signer (path-style).
* `az://` - Azure Blob Storage, Shared Key authorization.
* `gs://` - Google Cloud Storage XML API, GOOG4-HMAC-SHA256
  interoperability keys.

All are write-only and multiversion (the engine assumes both):

* every PUT creates a new immutable version; nothing mutates in place,
* conditional writes: ETag CAS (`If-Match`) and create-if-absent
  (`If-None-Match: *`). GCS has no ETag preconditions, so the backend reports
  the object *generation number* as both etag and version id and maps the
  engine's CAS onto `x-goog-if-generation-match`.
* versioned get/head/delete (`versionId` / `versionid` / `generation`),
  which is what makes timepoint reads possible.

One semantic difference from S3: Azure and GCS have no delete-marker
objects. A version-less DELETE *archives* the current version (the blob then
has no live version; old versions stay readable). The engine only relies on
get/head returning NotFound for a deleted current version, which all
backends provide.

URIs:

    fs:///path/to/dir
    s3://bucket?endpoint=https%3A%2F%2Fs3.example.cloud&region=eu-central-1&access_key=AK&secret_key=SK
    az://container?account=myaccount&key=<base64-account-key>
         [&endpoint=https%3A%2F%2Fmyaccount.blob.core.windows.net]
         [&path_style=true]        # Azurite/emulator: http://host:10000/<account>/...
    gs://bucket?access_key=GOOG...&secret_key=<hmac-secret>
         [&endpoint=https%3A%2F%2Fstorage.googleapis.com] [&location=auto]

Azure needs blob versioning enabled on the account (the dev server emulates
it; `enable_versioning()` issues Set Blob Service Properties). GCS needs
Object Versioning enabled on the bucket (`PUT ?versioning`).

### Layout of a container (bucket)

    manifest.bcv          binary manifest v4 (databases -> block lists, delete-list)
    bcv_kv.bcv            reserved: coordination KV store (SQLite db)
    <BLOCKID>.bcv         one object per 4 MiB block, blockid = md5(block) || random
    .leases/<db>.json     write leases (atomic create-if-absent)
    <prefix>/_delta_log/  Delta Lake transaction logs (see below)

### Delta chains and compaction

Writes are full-block-list replacements by default. With `--delta` a write
appends a sparse layer: a new manifest entry whose block list records only the
blocks that differ from its parent's image (CBS parent-delta format). A
logical database is therefore a chain: base + delta layers, addressed by a
monotonic version number that is a stable timepoint.

    blobsql write --delta app.db v2.sql     # append sparse layer
    blobsql query --at-version 2 app.db "SELECT ..."   # timepoint read
    blobsql compact app.db                  # serverless compaction
    blobsql history app.db                  # show the chain

`compact` is an ephemeral, lease-holding job (safe from a function/batch
worker). It resolves the image at a chain timepoint, writes a NEW full base
entry for that exact image (referencing already-stored, content-addressed
blocks — no block data moves), re-parents newer delta layers onto the new
base, and retires the superseded entries into the delete-list. Timepoints at
or above the compaction version keep resolving; older history is reclaimed
by `cleanup`. The store's multiversion semantics also give container
timepoints: `query --at-manifest <version-id>` reads the container as of any
historical manifest version.

### Delta Lake export (Spark-compatible)

`export-delta` writes a Spark-compatible Delta Lake table (Parquet part files
+ `_delta_log/NNNN.json` transaction log) from every user table of a
database. The export is fully serverless and daemon-less:

* Each invocation is a one-shot, idempotent, crash-safe tick: it exports the
  newest committed chain version newer than the one the log already covers,
  appends one log version (create-if-absent PUT — exactly one wins if several
  invocations race), and exits. Schedule it from cron/Lambda, or run
  `export-delta-daemon --interval N` for a local loop.
* Incremental: the log's `metaData.exportVersion` records the covered
  chain version; a tick with nothing new is a no-op.
* Append semantics: each tick adds new part files (content-addressed, so
  identical data is deduplicated for free) without removing old ones — the
  Delta table accumulates generations like an append-only log. Spark reads
  the union.
* Point-in-time: `--at-version V` / `--at-manifest ID` pin the export to a
  timepoint (an independent log prefix is recommended for pinned exports).
* `export-delta-all` ticks every database in the container.

    blobsql export-delta --prefix delta/app.db app.db       # one tick
    blobsql export-delta-all                                # tick all DBs
    blobsql export-delta-daemon --prefix delta/app.db --interval 60 app.db

**Import** mirrors the export, one table at a time:

    blobsql import-delta imported.db users --prefix delta/app.db

`import-delta` reads a single-table delta directory (the standard Spark
layout, or an export made with `--tables <one>`), decodes the active
Parquet part files (UNCOMPRESSED/GZIP/Snappy) and loads the rows in one
atomic write session — one lease held for the whole load (other writers
on the database wait; readers see the load at commit). For blobsql
exporter logs, which accumulate full-snapshot generations append-only,
the importer loads the newest generation only; for standard Spark logs
it uses the standard active-set semantics (adds minus removes).
`--append` appends to an existing table with a matching schema;
`--source <store-uri>` reads from a different store.

The Parquet writer/reader and the Delta log format are implemented in this
repository (stdlib only): PLAIN encoding, OPTIONAL columns, GZIP or
uncompressed, Data Page V1, Thrift compact protocol. SQLite types map to
Spark types (INTEGER→integer, BIGINT→long, REAL/FLOAT/DOUBLE→double,
TEXT/VARCHAR→string, BOOLEAN→boolean, BLOB→binary).

### Concurrency

Two write modes, both serverless:

**Phase 1 (lease + manifest CAS):** single writer per database, enforced by
a storage-native lease object (create-if-absent PUT with a TTL; renewed by
CAS on a token). Writers on disjoint tablespaces can commit concurrently
(the lease covers only the domains those tablespaces live on).

**Phase 2 (WAL mode, `wal=True`):** high-throughput concurrent writes via a
write-ahead log on blob storage. Writers append a WAL entry
(`_wal/<db>/<seq:020d>.json`, create-if-absent PUT — no lease, no manifest
CAS) and return immediately. A serverless applier (`apply_wal`) folds
pending entries into the manifest in batches with one CAS commit.

* WAL key is seq-only (`_wal/<db>/<seq:020d>.json`): create-if-absent on this
  key is an atomic seq allocation across processes — only one writer can
  claim a given seq; the loser retries with seq+1. The writer id lives inside
  the entry JSON, not in the key.
* Entries are full (first write or non-delta write) or delta (sparse
  overrides against the effective state: committed tip + pending WAL tail).
* Delta writers snapshot the effective state at session start (under the
  container lock) and detect staleness after append: if any entry below
  their seq appeared or was folded since the snapshot without being part
  of it, or any entry from their snapshot vanished without being folded
  (checked against the manifest's applied ring), the writer deletes its
  entry and raises `WalSnapshotStale`. The caller retries the whole
  session. The append + check + retract runs as one critical section
  under the container lock, which the applier holds for its whole run.
* The applier is an ephemeral, lease-holding job (same pattern as
  compaction). Crash-safe: the manifest CAS makes entries + `wal_seq` +
  applied-ring atomic. Stranded entries (seq <= wal_seq but not in the
  applied ring) are folded in by the next tick's repair pass.
* The applied ring (bounded to the newest 1024 (seq, writer) pairs) lets a
  writer verify after its PUT that its entry landed (not stranded).
* Applied entries are GC'd eagerly after the commit; `cleanup()` reclaims
  any that survive (e.g. applier crashed between commit and GC).
* Readers fold the pending WAL tail in-memory for fresh reads (opt-out with
  `--no-wal-tail`). Timepoint reads never apply the tail.
* Writers can opportunistically self-apply (`wal_self_apply_threshold`):
  after appending, if the WAL tail has grown past the threshold, the
  session runs one apply tick on exit.
* Read-your-writes (`consistency="strong"`) reads the WAL entry back from
  storage and verifies it.
* The applier's consistency guard validates each entry's base description
  (`base_cutoff` / `base_pending`, captured at snapshot) before folding; a
  rejected entry is tombstoned into a bounded `wal_skipped` ring instead of
  being folded, and its writer gets a retryable staleness error. Fold
  provenance is recorded on chain entries, so the guard's evidence survives
  the bounded ring aging out (ring-aging false tombstones are fixed).
* Full-sync mode (`consistency="folded"`, `serve --wal-sync`): a write
  returns success only after its own entry is **folded** into the manifest
  (pair in the applied ring) — success implies permanent, closing the
  append-to-fold ack gap; guard rejections surface as visible, retryable
  errors. Costs one fold pass of latency per commit.
* Consistency is tunable per write — `consistency=...` in the Python API,
  `--consistency` on the CLI, and the `synchronous_commit` GUC through the
  wire (PostgreSQL semantics, per request). Ack points, guarantees, and
  failure mechanisms: [docs/write-path-consistency.md](docs/write-path-consistency.md).
* Phase 1 and Phase 2 interop freely: WAL writes build on Phase 1 commits
  and vice versa.
* Any number of concurrent readers. Readers poll the manifest (cheap GET,
  conditional on ETag) to discover new commits; already-cached blocks are
  never re-fetched, so a commit never invalidates a reader's cache.
* Orphan blocks (uploaded but never committed) and blocks on the
  manifest delete-list are reclaimed by `cleanup`.

The `FileSystemBackend` uses `flock(2)` cross-process locks for conditional
writes (If-None-Match / If-Match) and atomic (temp file + `os.replace`)
pointer writes to match the server-side atomicity of S3/Azure/GCS. Its
remaining concurrency differences from real object stores are lower-risk
(per-instance version-id counters, `list()` pairing) — see
[docs/fs-backend-concurrency.md](docs/fs-backend-concurrency.md) before
interpreting `fs://` test failures under concurrency.

### CLI (Phase 2)

```
blobsql write app.db init.sql --wal              # append WAL entry
blobsql write app.db data.sql --wal --delta      # delta WAL entry
blobsql write app.db data.sql --wal --wal-self-apply 5  # self-apply at >=5 pending
blobsql apply app.db                             # fold WAL into manifest
blobsql wal-list app.db                          # list pending WAL entries
blobsql query app.db "SELECT ..."                # includes WAL tail by default
blobsql query app.db "SELECT ..." --no-wal-tail  # committed state only
```

The CLI `write` command automatically retries on `WalSnapshotStale` and
`IntegrityError` (the working copy may include a concurrent writer's
pending WAL entry).

### PostgreSQL wire interface (pgwire)

`blobsql serve` exposes blobsql databases over the PostgreSQL wire protocol
v3, so standard clients (psycopg3, DuckDB's postgres extension, psql) can
connect. Strictly additive: the SQLite CLI and Python API are unchanged, and
every write still goes through the normal serverless writer path — the
server holds no authoritative state and can be killed at any moment without
losing committed data.

```
blobsql --store fs:///data/app serve --port 5432 --auth scram --user app --password secret
# instance mode: each instance is its own container; branches are
# databases within it (forked with `blobsql copy`, copy-on-write):
blobsql serve --instances instances.json --users users.json --auth scram
# connect with dbname "app" (the instance's main database) or "app/branch1"
# Phase 2 WAL writes through the wire (no lease, no manifest CAS; a
# background applier folds entries into the manifest):
blobsql --store fs:///data/app serve --wal --port 5432
```

Design points: writers serialize per database on a store-side lease in the
default Phase-1 mode, or append WAL entries without serializing in
`--wal` mode (autocommit writes retry snapshot races internally; explicit
transactions commit optimistically and fail with SQLSTATE 40001 on a
concurrent-write race, so the client retries the whole transaction) —
multi-writer verified through the wire in both modes; instance = container,
branch = database within it (no cross-instance branching); schemas
flattened to `public`; SCRAM-SHA-256 auth with ephemeral startup-injected
user config and per-database CONNECT grants; simple + extended query
protocols, explicit transactions, COPY IN/OUT (text + binary), and a
pg_catalog/information_schema emulation subset; declared-type-driven
result column OIDs with a special-type codec framework (uuid stored as
blob16, scalar json/jsonb with validated text params and the jsonb binary
format, timestamp/timestamptz stored as int64 microseconds, and
PostgreSQL array types end to end — text and binary wire
formats, subscripts, ANY/ALL, unnest, ARRAY[] literals, @>/<@/&& and 17
array functions); per-request write
consistency via the `synchronous_commit` GUC (`SET`/`SET LOCAL`/`SHOW`/
`RESET`, PostgreSQL semantics — `--wal-sync` sets the connection default to
`remote_apply`). Verified with psycopg3 and DuckDB (ATTACH over trust and
SCRAM).

Full design and the supported-functionality list:
[docs/pgwire-interface.md](docs/pgwire-interface.md).
The full write path and the consistency settings (ack points, guarantees,
failure mechanisms, monitoring):
[docs/write-path-consistency.md](docs/write-path-consistency.md).
Backlog for the next implementation phases:
[docs/implementation-plan.md](docs/implementation-plan.md).
Building hosted, branchable database instances on blobsql:
[docs/instances-and-branching.md](docs/instances-and-branching.md).
Evaluation of running Unity Catalog OSS on the pgwire interface
(verified with the real PostgreSQL JDBC driver):
[docs/unity-catalog-pgwire.md](docs/unity-catalog-pgwire.md).

### MongoDB wire interface (mongodb)

`blobsql serve --protocol mongodb` exposes the same databases over the
MongoDB wire protocol (OP_MSG plus the legacy OP_QUERY initial
handshake), so standard drivers connect — verified with pymongo 4.20.3.
Strictly additive like pgwire: the SQLite CLI and Python API are
unchanged, and every write still goes through the normal serverless
writer path.

```
blobsql --store fs:///data/app serve --protocol mongodb --port 27017 --auth trust
# connect with pymongo:
#   MongoClient("mongodb://127.0.0.1:27017/?directConnection=true")["app"]
```

**Shared namespace — one store, three dialects.** The `$db` field of each
command routes through the same `Backend.resolve` as pgwire; a MongoDB
collection is the SQLite table `(_id BLOB PRIMARY KEY, doc TEXT)` in that
database, documents stored as relaxed Extended JSON v2 text. The
collection is immediately visible to pgwire and direct SQLite as a plain
table, and read-path queries run through SQLite's JSON1 functions
(`json_extract`, `json_type`, `json_each`) — including the expression
indexes on JSON paths that `createIndexes` builds.

Supported surface (all five design phases done): insert/find/update/
delete with driver-side cursor batching; the common query operators
(`$gt`/`$gte`/`$lt`/`$lte`/`$ne`/`$in`/`$exists`/`$regex`/`$elemMatch`/
`$all`/`$size`/`$and`/`$or`/`$nor`, dot notation with array indices);
update operators (`$set`/`$unset`/`$inc`/`$push`/`$pull`/`$addToSet` with
`$each`), multi-update and upsert; inclusion/exclusion projections and
multi-key sort; the `aggregate` command (`$match`/`$project`/`$addFields`/
`$set`/`$group` with `$sum`/`$avg`/`$min`/`$max`/`$first`/`$last`/`$push`/
`$addToSet`/`$sort`/`$skip`/`$limit`/`$unwind`/`$count`, stages executed
in Python over read-path documents with leading `$match` pushed down as a
SQL pre-filter); `count`, `distinct`, `createIndexes`/`listIndexes`/
`dropIndexes` (unique indexes enforced), `findAndModify`, `create`/`drop`
collection, `dropDatabase`, `listDatabases`/`listCollections`.

Deliberate limits: trust auth only for now (SCRAM later); databases must
exist (created on the SQLite/CLI side — there is no implicit database
creation); multi-document transactions are out of scope; `$lookup` and
aggregation expression operators are deferred; unsupported commands and
operators answer clean errors (`CommandNotFound`/`BadValue`), never wrong
results. Documents are stored as JSON text and queried via SQLite's JSON
functions; updates and aggregation stages run fetch-transform in Python
inside one write session per command.

The full supported/not-supported contract (every command, operator,
stage, error code, and known gap):
[docs/mongodb-commands.md](docs/mongodb-commands.md).
Design and implementation history:
[docs/mongodb-wire.md](docs/mongodb-wire.md).

## License

blobsql is released under the MIT License. See the `LICENSE` file for the
full text (Copyright (c) 2026 blobsql authors).

Everything in this repository is MIT-licensed and written for this project.
SQLite itself is public domain (sqlite.org/copyright.html). No third-party
runtime dependencies: Python standard library only.
