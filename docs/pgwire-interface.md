# PostgreSQL wire interface (pgwire)

`blobsql serve` exposes blobsql databases over the PostgreSQL wire protocol
v3, so standard PostgreSQL clients — psycopg3, DuckDB's postgres extension,
psql — can connect and query. It also provides an instance/branch model
(below) for building hosted, branchable database offerings on top of
blobsql — see [instances-and-branching.md](instances-and-branching.md).

## Goals and constraints

- **Strictly additive.** The SQLite CLI and Python API are unchanged; the
  wire frontend is a new module (`src/blobsql/serve/`) that reuses the
  existing reader/writer paths.
- **Durability stays entirely a property of the object store.** Every write
  goes through the normal serverless writer path (lease → local SQLite
  working copy → block upload → atomic manifest CAS). The server holds no
  authoritative state and can be killed at any moment without losing
  committed data; configuration (users, instance map) is ephemeral,
  startup-injected config.
- **Multi-writer functions; single-writer is a deployment guide, not a
  hard constraint.** Phase 1 (default): writers serialize per database on
  a store-side lease — competitors wait (poll every 0.5 s, up to
  `lease_wait`, default 60 s) and then fail cleanly with `55P03` — no lost
  updates. Verified with concurrent clients through the wire, both within
  one server process and across two server processes on the same store,
  with the ground truth read directly from the store. Single-machine
  deployments are common, which is why the defaults lean single-writer
  (an explicit transaction holds the lease for its whole BEGIN..COMMIT
  span, TTL 3600 s). Phase 2 (`serve --wal`, see "WAL write mode" below):
  non-serialized writers append WAL entries; verified with concurrent
  wire writers through one server with the background applier running,
  ground truth read from the store.
- **Only the features needed now.** The compatibility suite lives with
  the consuming project; this doc lists what is implemented and what is
  deliberately not.
- **Dialect-agnostic core.** The serve package is split so further
  frontends can be added without touching the execution engine — the
  MongoDB wire protocol frontend (`mongowire.py` + `mql.py` +
  `aggregate.py` + `bson.py`) is the proof; see
  [mongodb-wire.md](mongodb-wire.md).
- **Ephemeral-process emulation for unmappable features.** A
  PostgreSQL feature with no SQLite mapping may be implemented inside
  the ephemeral Python server process (creative BLOB/TEXT storage
  mappings with per-type codecs; PostgreSQL functions executed in
  Python with pre/post filtering around the SQLite query) — under the
  hard constraint that the process holds no authoritative state: all
  emulated state lives in the same blobsql database as ordinary tables
  through the normal write path. Every emulation documents its
  pushdown path as a future step. First application: running Unity
  Catalog OSS on pgwire — see
  [unity-catalog-pgwire.md](unity-catalog-pgwire.md).

## Architecture

```
src/blobsql/serve/__init__.py   dialect-agnostic core
src/blobsql/serve/pgwire.py     PostgreSQL wire protocol v3 handler
src/blobsql/serve/mongowire.py  MongoDB wire protocol (OP_MSG) handler
src/blobsql/serve/mql.py        MQL -> SQL translation + extJSON storage codec
src/blobsql/serve/aggregate.py  aggregation pipeline execution (Python stages)
src/blobsql/serve/bson.py       BSON codec (ObjectId, datetime, binary, regex)
src/blobsql/serve/scram.py     SCRAM-SHA-256 server-side auth
src/blobsql/cli.py              `blobsql serve` subcommand
tests/test_pgwire.py            stdlib-only protocol client + tests
tests/test_mongodb*.py          MongoDB wire tests (raw-socket client helper)
```

- `Backend` — maps a client-visible database name to a blobsql database
  (through an `InstanceRouter`), holds the auth configuration, and executes
  SQL through the existing reader/writer paths. Shared by all connections.
- `ConnectionState` — per-connection context: the resolved database and the
  explicit transaction (one `WriteSession` whose lease is held for the whole
  BEGIN..COMMIT span, plus its working-copy connection). Dropping the
  connection rolls the transaction back.
- `Server` — generic threaded TCP server; a frontend only supplies a handler
  class `handler(sock, backend)` with a `run()` method.
- `PGHandler` — protocol framing, startup negotiation, authentication, the
  simple and extended query loops, COPY, and SQLSTATE error mapping.

Reads run on the blobsql read path (no lease, snapshot cache through the
block cache); writes run on the serverless write path. The per-connection
write consistency defaults to `consistency="strong"` (a committed write is
visible to a fresh poll before the commit returns, so the next connection
sees it) and is tunable per request through the `synchronous_commit` GUC
(see "Per-request consistency" below).

## WAL write mode (`serve --wal`)

Phase 2 writes through the wire: instead of lease + manifest CAS, every
write appends a WAL entry (`_wal/<db>/<seq:020d>.json`, create-if-absent
PUT — no lease, no CAS) and returns; a serverless applier folds pending
entries into the manifest in batches. Readers fold the pending WAL tail,
so a committed write is visible to the next read immediately, before the
applier runs.

```
blobsql --store fs:///data/app serve --wal --port 5432
# options: --wal-apply-interval SECONDS (default 2; 0 = no background
#   applier, drive ticks with `blobsql apply` or another process)
#          --wal-self-apply N (opportunistic self-apply threshold)
#          --wal-max-retries N (internal retries of an autocommit write
#   that keeps losing the snapshot race; default 10)
#          --wal-sync (full-sync mode: ack only after fold, see below)
#          --wal-sync-timeout SECONDS (default 30)
#          --wal-apply-lease-ttl SECONDS (applier lease TTL, default 300;
#   bounds how long a crashed applier blocks folding)
```

Tombstone-rate monitoring: `blobsql apply` output carries `skipped`
(per-tick guard rejections) and `skipped_total` (cumulative counter in
the manifest); `WalApplier.tick()` stats carry per-tick `skipped`. A
sustained nonzero rate is the smoke signal that bases are going stale
under your workload.

**Full-sync mode (`--wal-sync`)**: a write returns success only after
its own WAL entry is **folded into the manifest** (its `(seq, writer)`
pair appears in the applied ring), via self-apply + poll. Success then
implies folded implies permanent — a folded entry can never be
tombstoned — which closes the append-to-fold silent-loss window: guard
rejections (including ring-aging false tombstones on large tails)
surface as retryable errors (`40001`) instead of silent loss. Cost: one
fold pass of latency per commit (concurrent writers share apply runs).
Do not mix sync and async WAL writers on the same database. Design and
verification: [wal-sync-mode.md](wal-sync-mode.md).

Semantics per write path:

- **Autocommit writes and COPY** run as one WAL entry per batch (same
  atomicity as the Phase-1 single manifest commit). They use delta entries
  (sparse overrides against the effective-state snapshot) so a concurrent
  writer is *detected* instead of clobbered. Snapshot races
  (`WalSnapshotStale`) and `IntegrityError` from a concurrent pending row
  are retried internally, bounded by `--wal-max-retries`; exhaustion
  surfaces as `40001`.
- **Explicit transactions** are optimistic: BEGIN takes no lease and
  snapshots the effective state; statements run on that working copy
  (repeatable-read within the transaction); COMMIT appends one entry. If a
  concurrent writer raced the transaction, COMMIT fails with SQLSTATE
  `40001` (serialization failure), the transaction is rolled back, and the
  client retries the whole transaction — standard PostgreSQL behavior.
- **The background applier** (`WalApplier`) ticks every
  `--wal-apply-interval` seconds over every known database, skipping
  databases with no pending entries (no lease taken when idle). It is
  stateless and crash-safe: if the server dies, entries stay pending,
  readers still see them, and the next tick (this server, another process,
  or `blobsql apply`) folds them.

Engine-level hardening that this mode relies on (also benefiting the CLI
`--wal` path): the staleness check is aware of the manifest's applied ring
(an applier folding entries between a writer's append and its check is
detected, and a folded entry is never mistaken for a retraction); the
append + check + retract runs as one critical section under the container
lock, which `apply_wal` holds for its whole run — so an in-process
applier cannot fold an entry in that window; and the applier validates
each entry's base description (`base_cutoff` / `base_pending`, captured
at snapshot time) against the fold position before folding — an entry
whose base was retracted or replaced is tombstoned into the manifest's
`wal_skipped` ring instead of being folded, and writers whose entries
are tombstoned get a retryable snapshot-stale error.

Limits: do not run Phase-1 and WAL writers against the same database
concurrently (WAL sessions take no lease, so the Phase-1 lease does not
serialize them); in async mode a writer whose pair-check passes can
still be tombstoned later (multi-writer base retraction, or ring-aging
false tombstones on tails larger than the ring bound — reproduced) —
use `--wal-sync` for writes that must not be silently lost (see above);
every committed write
appends one chain entry, so run `blobsql compact` periodically like any
delta-mode usage.

## Per-request consistency: the `synchronous_commit` GUC

The write consistency level is tunable per request through the standard
PostgreSQL parameter, with PostgreSQL spelling and semantics. The mapping
to blobsql write-path consistency levels:

| `synchronous_commit` value | WAL mode (`serve --wal`) | Phase 1 (default) |
|---|---|---|
| `off`, `local` | `eventual` — ack after the WAL append + staleness check | `eventual` — ack after the manifest CAS, no read-back |
| `on`, `remote_write` | `strong` — ack after read-back of the entry and blocks | `strong` — ack after CAS + read-back (the default) |
| `remote_apply` | `folded` — ack only after the entry is folded into the manifest | `strong` (every Phase-1 commit is a manifest CAS — folded by construction) |

Semantics, as in PostgreSQL:

- `SET synchronous_commit = ...` outside a transaction sets the session
  default; a bare `SET` inside a transaction behaves like `SET LOCAL`.
- `SET LOCAL ...` scopes the value to the current transaction's COMMIT;
  outside a transaction it is a no-op. `SET SESSION ...` is session-wide;
  `RESET` restores the default; `SHOW` reports the effective value.
- The value is read at COMMIT time, so `SET LOCAL` inside a transaction
  controls that transaction's commit consistency.
- The connection default derives from the server flag: `--wal-sync` sets
  it to `remote_apply`; otherwise `on`.
- Unknown parameter names and invalid values are rejected with SQLSTATE
  `22023`; malformed `SET` syntax with `42601`.

What each ack point guarantees, the residual risks of the async levels
(multi-writer base retraction can tombstone an already-acked entry; use
`remote_apply` for writes that must not be silently lost), the failure
mechanisms, and monitoring are documented in
[write-path-consistency.md](write-path-consistency.md).

## Instance model (hosted, branchable databases)

- **Instance = own blobsql container.** Each instance gets its own
  store + manifest, inheriting the manifest version chain, container
  timepoints (`poll_at`), and multiversion blocks as designed.
- **Branch = database within the instance's container**, forked with
  `Container.copy_database` — verified to share all blocks with no data
  movement, i.e. an instant copy-on-write fork with its own chain version,
  WAL, and lease. This is Neon's project→branches model on blobsql's native
  mechanism.
- **No cross-instance branching** (matches Neon/Databricks: instances are
  branched individually, never as a fleet at a version). Blocks are
  container-scoped, so a cross-instance copy is a full copy.
- **Routing:** the startup packet's `database` name resolves as
  `instance` → the container's `main` database (configurable with
  `--default-db`), and `instance/branch` → the `branch` database. Unknown
  instances/branches are rejected at startup with `3D000`.
- **`pg_database`** lists the routed container's databases as wire names
  (the instance's branches); `current_database()` and
  `information_schema.tables.table_catalog` report the wire name.
- **Schemas are flattened to `public`.** Multi-schema support is deferred;
  Databricks catalogs/schemas are a separate control-plane metadata layer,
  resolved by the query layer, never by the PG server.

## Running

Legacy single-container mode (the PG database name is the blobsql database
name inside the one container):

```
blobsql --store fs:///data/app serve --port 5432 --auth scram \
        --user app --password secret
```

Instance mode — explicit map (any backend):

```
# instances.json: {"app": "s3://bucket-app?...", "analytics": "fs:///data/analytics"}
# users.json:     {"users": {"app": {"password": "secret", "databases": ["app"]}}}
blobsql serve --instances instances.json --users users.json --auth scram --port 5432
# connect with dbname "app" (main database) or "app/branch1" (branch)
```

Instance mode — `fs://` root convention (containers opened lazily at
`<root>/<instance>`):

```
blobsql serve --store-root fs:///data/instances --port 5432
```

All of this can also live in the JSON config file (`"instances"`,
`"store_root"`, `"users"`, `"cache"` keys), which is the natural shape for
a control plane launching the server.

## Authentication and authorization

Auth modes (`--auth`): `trust`, `password` (cleartext), `md5`, `scram`.
Legacy modes are kept for tools integration; SCRAM-SHA-256 is the real mode.

- **SCRAM-SHA-256** (RFC 5802 / RFC 7677, no channel binding — the frontend
  refuses SSL, so only the `n,,`/`y,,` GS2 headers are accepted). Verifiers
  are computed from the configured plaintext password on the fly (fresh
  salt per handshake, PBKDF2-HMAC-SHA256, 4096 iterations), or parsed from
  a precomputed PostgreSQL `pg_authid`-format verifier
  (`SCRAM-SHA-256$<iterations>:<salt>$<stored-key>:<server-key>`), so a
  credential store can hold verifiers instead of plaintext. Unknown users
  get a full mock exchange that fails at the proof check (no user
  enumeration), like PostgreSQL's mock authentication. Validated against
  the RFC 7677 example vector and real psycopg3/DuckDB clients.
- **User configuration is ephemeral, startup-injected** (`--users` JSON
  file, `BLOBSQL_SERVE_USERS`, or a `"users"` config key) — the server
  holds no authoritative user database. Entries are a plain password
  string, or `{"password": ..., "verifier": ..., "databases": [...]}`.
- **`authorize(user, database)`** is a CONNECT-grant hook mirroring
  PostgreSQL's per-database CONNECT privilege: default allow; a user entry
  with a `databases` list is restricted to those wire names, denial is
  `42501` (FATAL at startup).

## Supported PostgreSQL functionality

**Protocols**

- Startup protocol v3; SSL/GSSAPI requests refused (`N`) with plain
  continuation; cancel requests accepted.
- Simple query protocol, including multi-statement batches: all-read
  batches run on the read path; a batch containing a write runs as ONE
  implicit transaction (one write session, one atomic manifest commit);
  transaction-control keywords dispatch per statement.
- Extended query protocol (Parse/Bind/Describe/Execute/Sync/Flush/Close) —
  what psycopg3 uses by default — with `$n` parameters translated
  quote-aware to `?` placeholders, text and binary parameter formats,
  named prepared statements and portals.
- `COPY table [(cols)] FROM STDIN` over both simple and extended protocols,
  in text format (`\N` nulls, backslash escapes) and the PostgreSQL binary
  format (`FORMAT BINARY` — what DuckDB's postgres writer sends; column
  types decode per the catalog's declared-type OIDs, gated to the OIDs
  whose binary form is well-defined: bool, bytea, int2/4/8, float4/8,
  text/varchar, uuid). Quoted and `"public"`-qualified identifiers are
  accepted.
- DuckDB's postgres writer (verified by packet capture) always sends
  `COPY "public"."table" ("col", ...) FROM STDIN (FORMAT BINARY)` with
  quoted, schema-qualified identifiers, wrapped in
  `BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ` ... `COMMIT` — so
  one DuckDB `INSERT INTO attached_table SELECT ...` is one write session
  and one atomic commit, lease held for the whole load. It reads results
  back via `COPY ... TO STDOUT (FORMAT BINARY)`.
- `COPY (query) | table TO STDOUT` in text format and the PostgreSQL
  binary format — DuckDB's postgres extension reads all result data this
  way.

**Transactions**

- `BEGIN`/`START`, `COMMIT`/`END`, `ROLLBACK`, `SAVEPOINT`/`RELEASE`/
  `ROLLBACK TO` (passed through to SQLite).
- Failed-transaction state: statements inside a failed transaction are
  rejected with `25P02` until rollback; `COMMIT` in a failed transaction
  rolls back and reports `ROLLBACK`, as PostgreSQL does.
- An explicit transaction holds one write session (and its lease) for the
  whole BEGIN..COMMIT span (lease TTL 3600 s); competitors wait on the
  lease (up to `lease_wait`, then `55P03`).
- Connection drop rolls back the open transaction; `ReadyForQuery` carries
  the real idle/in-transaction/failed status byte.
- `DISCARD ALL` is a no-op outside transactions (error inside one).

**Catalog emulation** (subset, built in-memory per query from
`sqlite_master` when the query references catalog objects)

- `information_schema.tables`, `information_schema.columns`.
- `pg_catalog`: `pg_namespace`, `pg_class`, `pg_attribute`, `pg_type`,
  `pg_description`, `pg_constraint`, `pg_indexes`, `pg_settings`,
  `pg_database`, `pg_tables`, `pg_enum`.
- Unqualified catalog names resolve through TEMP views onto the attached
  `pg_catalog` database (real PostgreSQL resolves them through the implicit
  pg_catalog search path; DuckDB's postgres extension relies on this).
- Base types carry PostgreSQL's conventional OIDs; SQLite declared types
  map to pg typenames for the catalog.

**SQL compatibility rewrites** (applied to every statement)

- `"public".` schema qualifier stripped (the only emulated schema).
- `expr::type` cast syntax rewritten to `CAST(expr AS type)`.
- Column aliases colliding with SQLite reserved words quoted
  (e.g. DuckDB emits `AS notnull`).
- `a ILIKE b` rewritten to `lower(a) LIKE lower(b)` (simple operands;
  complex ones fail loudly rather than misrewriting).
- `FOR UPDATE`/`FOR SHARE` locking clauses (incl. `NOWAIT`,
  `NO KEY UPDATE`, `KEY SHARE`) stripped — SQLite has no row locks; in
  Phase-1 lease mode the store-side write lease already serializes
  writers (see docs/unity-catalog-pgwire.md).
- `ALTER TABLE ... ALTER COLUMN ... TYPE` intercepted as a documented
  no-op (SQLite's dynamic typing makes it vacuous for stored values).
- GUC handling: multi-word names (`SHOW TRANSACTION ISOLATION LEVEL`);
  fixed answers for untracked GUCs (isolation read committed, UTC,
  server_version 16.0, ...); benign SET/RESET accepted as no-ops;
  `SET SESSION CHARACTERISTICS AS TRANSACTION ...` accepted. `SHOW`
  answers Describe with a RowDescription (JDBC clients rely on it).

**Scalar functions**: `version()`, `current_database()`,
`current_setting(name)` (timezone, server_version,
standard_conforming_strings, client_encoding), `pg_encoding_to_char()`,
`to_regclass()`, `split_part()`.

**Type mapping** (text result format): int → int8 (20), float → float8
(701), str → text (25), bytes → bytea (17, `\x` hex), bool → bool (16,
`t`/`f` text — SQLite stores 0/1), NULL → length -1. Column OIDs come
from the source columns' **declared types** where the statement shape is
resolvable (simple single-table SELECTs: `*`, column refs, aliases,
qualified names), with value inference (first non-NULL value) as the
fallback for expressions, joins, subqueries and CTEs. Empty result sets
and NULL-first rows therefore report the declared type instead of text.
Declared OIDs are gated to **wire-safe types** — those the frontend can
encode correctly (bool, int, float, text, bytea, numeric, uuid,
timestamp/timestamptz, json/jsonb, arrays); `date` declarations still
fall back to value inference until their own codec lands, so an OID is
never emitted for a stored format we do not control. Binary parameter
decoding supports bool/int2/int4/int8/float4/float8/bytea/string OIDs
plus everything with a codec (uuid, json/jsonb, timestamp/timestamptz,
arrays).

**Special-type codecs** (`src/blobsql/serve/codecs.py`, one codec per
type, consulted on both the parameter and the result path before the
inline scalar handling). Codecs today: **uuid** (OID 2950, storage
**blob16** — a 16-byte BLOB), **json/jsonb** (OIDs 114/3802, storage
JSON text as given; jsonb binary = version byte + UTF-8 JSON text),
**timestamp/timestamptz** (OIDs 1114/1184, storage **int64
microseconds since the Unix epoch, UTC** — plain INTEGER, so ordering
and range comparisons are native; wire binary is PostgreSQL's int64 µs
since 2000-01-01, translated by the codec; `timestamp` values are
read/written as UTC, a documented simplification vs the session
TimeZone). The uuid codec in detail:

- Bind parameters declared as uuid decode from text (hyphenated, plain
  32-hex, `{braced}`, `urn:uuid:`-prefixed, any case) or binary (exactly
  16 bytes) to the blob16 form; invalid input is rejected with SQLSTATE
  `22P02`.
- Result values encode back to canonical lowercase hyphenated text
  (and 16 raw bytes in binary COPY); values stored as TEXT (see the
  caveat below) are normalized on the way out.
- DDL passes `uuid` through as the declared type; `pg_type`,
  `pg_attribute.atttypid` and `information_schema.columns.data_type`
  report it.
- **Caveat:** uuid values written as SQL string literals store as TEXT
  (SQLite applies no conversion on literal insert). The read path
  normalizes them, but they do not compare equal to blob16 values in
  WHERE clauses — write uuid values through bind parameters (what
  drivers do). Timestamp codecs share the pattern: literal-written
  TEXT normalizes on read, but compares as TEXT against int64-µs
  values in WHERE clauses.
- **Agreed direction for further codecs**: `numeric` accepts the full
  pgwire range on the wire but maps to SQLite's representable range
  (int64/float64), with a warning at table creation that precision is
  bounded; `date` (int32 days) is the next candidate; each further
  special type gets its own codec module entry.

**Error mapping** (SQLSTATE): unique violation `23505`, foreign key `23503`,
not-null `23502`, undefined table `42P01`, undefined column `42703`,
syntax error `42601`, unknown database `3D000`, authentication failed
`28P01`, insufficient privilege `42501`, failed transaction `25P02`,
duplicate/no transaction `25001`/`25P01`, serialization failure `40001`,
lock not available `55P03`, read-only `25006`, bad COPY format `22P04`,
feature not supported `0A000`.

## Verified clients

- **psycopg3 3.3.11**: default transaction mode (issues BEGIN itself),
  autocommit, parameterized queries, rollback, `UniqueViolation` with
  sqlstate 23505, `cursor.copy()` with NULLs and inside transactions,
  SCRAM login, instance/branch routing, CONNECT-grant denials.
- **DuckDB 2.0.1**: `ATTACH ... (TYPE postgres)` over both trust and
  SCRAM-SHA-256; catalog discovery queries execute; SELECTs return correct
  rows; tables loaded via COPY by another client are visible (cross-client
  visibility through the store); kill-server durability proven (a fresh
  container + cache reads writes made through the server directly from the
  store).

## Known limitations (deliberately not implemented yet)

- `RETURNING` (rejected at Parse with `0A000`), binary result formats,
  writable CTEs (`WITH ... INSERT/UPDATE/DELETE`).
- Type codecs beyond uuid/json/jsonb/timestamp/timestamptz/arrays
  (date, numeric, ...) are individual future items; result-column OIDs
  for unresolvable statement shapes (expressions, joins, CTEs) still
  rely on value inference — a timestamp column in a join reports its
  inferred OID, not 1114.
- Multi-schema: only `public` exists; schema-qualified names beyond it are
  rejected. The schema→database mapping option is deferred.
- No admin SQL surface: instance/branch lifecycle goes through the blobsql
  API/CLI (`create`, `copy`, `delete`), not through the wire protocol.
- The server defaults to Phase-1 write sessions; WAL mode is opt-in
  (`serve --wal`, see above). Tablespace-aware leasing through the wire
  (restricting a session to the tables a statement touches) is backlog.
- Mixed write modes: Phase-1 and WAL writers must not write the same
  database concurrently (WAL sessions take no lease). Sequential interop
  is supported and tested at engine level.
- The `fs://` test emulator's concurrency semantics still differ from
  real object stores in lower-risk ways (per-instance version-id
  counters, `list()` pairing) — see
  [fs-backend-concurrency.md](fs-backend-concurrency.md) before
  interpreting `fs://` concurrency test failures.

## Testing

`tests/test_pgwire.py` (52 tests) uses a stdlib-only `PGClient` that speaks
the simple, extended, COPY, and SCRAM protocols directly over a socket — no
psycopg dependency. Coverage includes the RFC 7677 example vector, SCRAM
handshakes (success, wrong password, unknown user, precomputed verifier,
default password), CONNECT grants, instance routing/isolation/`pg_database`
listing, the root-prefix router, and the durability property (writes
committed through the server are read straight from the container,
bypassing the server). `tests/test_serve_wal.py` (17 tests) covers WAL mode
through the wire: tail-fold visibility before apply, explicit transactions
(COMMIT/ROLLBACK and the 40001 conflict), COPY, the extended protocol,
batch atomicity, the background applier thread, 8 concurrent wire writers
with ground truth read from the store, full-sync mode (`--wal-sync`
wiring), and the `synchronous_commit` GUC (SHOW/SET/RESET session and
transaction-scoped semantics, invalid values, per-request ack points —
`off` acks before fold, `remote_apply` acks after). `tests/test_pgwire_types.py`
(12 tests) covers the type layer: the uuid codec (text and binary parameters,
blob16 storage verified via `typeof()`, canonical read-back, 22P02 on invalid
input, literal-insert normalization), declared-type RowDescription OIDs
(empty result sets and NULL-first rows keep the declared type; aliases and
qualified refs resolve; expressions fall back to value inference), catalog
reporting of uuid, binary COPY of uuid columns, bool columns (OID 16 with
`t`/`f` text and binary encoding, including COPY), and the wire-safe gate
(date/timestamp declarations fall back to value inference while the catalog
still reports the declared type). CI runs the full suite
on Python 3.13 with no deselected tests.
