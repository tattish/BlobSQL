# Unity Catalog OSS on the pgwire interface — evaluation and plan

Goal: run the unmodified Unity Catalog OSS server
(`github.com/unitycatalog/unitycatalog`) against a blobsql database
through `blobsql serve` (pgwire), with the UC integration suite as the
acceptance criterion. This document records the evaluation (with
verified probe results), the architectural rule that shapes the
implementation, the per-gap strategies, and the phased plan.

Status: **phase 1 done** (parsing fixes + timestamp codec, verified
through real pgjdbc 42.7.4); phase 2 (real UC server spike) is next.
Phase 0 (evaluation) and phase 1 records are below.

## What UC OSS requires (verified from its repository, main branch)

- Java server: Hibernate 6 + HikariCP + Casbin (JDBC adapter for
  authorization policies), configured through `etc/conf/hibernate.properties`
  — a plain JDBC URL, so the PostgreSQL JDBC driver (pgjdbc) over
  pgwire is the integration point. Upstream tests run on H2,
  PostgreSQL and MySQL.
- Schema management is in flux upstream: historically Hibernate
  auto-DDL at server start; currently moving to per-database SQL steps
  (`server/src/main/resources/db/migration/<db>/V*.sql`) applied by
  `bin/uc-migrate` / `start-uc-server --upgrade-schema`, tracked in a
  `uc_schema_history` table. The PostgreSQL baseline
  (`postgresql/V1__baseline_0_7.sql`) is 18 tables + 9 indexes using
  `timestamp(6)`, `uuid`, `oid`, `varchar(N)`, named unique/FK
  constraints and CHECK constraints; V2 is
  `ALTER TABLE ... ALTER COLUMN ... TYPE text`.
- UC's own concurrency model is application-level leasing
  (`uc_storage_cleanup_tasks` with `lease_token` / `lease_expires_at`),
  not database row locks — aligned with the blobsql write model.

## Verified current state (real pgjdbc 42.7.4 against blobsql)

Probed with the actual UC migration SQL and Hibernate-shaped DML,
through the real PostgreSQL JDBC driver (Java 21), with server-side
SQL capture. Full transcripts were produced during the evaluation;
the summaries below are the load-bearing facts.

**Works today:**

- Connect, startup negotiation, trust auth (SCRAM expected to work;
  pgjdbc supports SCRAM-SHA-256 and blobsql serves it).
- The entire UC V1 baseline DDL: 27/27 statements through both
  psycopg3 and pgjdbc.
- INSERT with UUID / timestamp / string / int / long / boolean bind
  parameters; `WHERE id = ?` with a UUID parameter matches (the blob16
  codec path).
- Reads: `getString`, `getObject(UUID.class)`, `getTimestamp`,
  `getBoolean`, `getLong`, `getCharacterStream` — values round-trip.
- Explicit transactions, `executeBatch`, parameterized
  `LIMIT ? OFFSET ?`, LIKE with parameters, timestamp range
  comparisons, `setReadOnly`.
- `setString` / `setCharacterStream` on UC's `oid` columns.

**Verified gaps** (status after phase 1):

| # | Gap | Evidence | Status |
|---|---|---|---|
| 1 | `SHOW TRANSACTION ISOLATION LEVEL` failed: blobsql misparsed the multi-word GUC name | pgjdbc `getTransactionIsolation()` | **fixed** — multi-word GUC parsing + fixed-answer table; verified `isolation=2 (read committed)` through pgjdbc |
| 2 | UC V2 migration `ALTER TABLE ... ALTER COLUMN ... TYPE text` | SQLite syntax error near `TYPE` | **fixed** — intercepted as a documented no-op in `_run_one`; verified through pgjdbc |
| 3 | `ilike` operator | SQLite syntax error | **fixed** — rewritten to `lower(a) LIKE lower(b)`; verified through pgjdbc |
| 4 | `SELECT ... FOR UPDATE` | SQLite syntax error | **fixed** — clause stripped (lease provides the semantic in Phase-1 mode); verified through pgjdbc |
| 5 | JDBC `DatabaseMetaData.getTables()/getColumns()` | pgjdbc sends heavy pg_catalog SQL: `~` regex operator, `pg_catalog.pg_get_expr`, window functions, joins over `pg_namespace`/`pg_class`/`pg_attribute`/`pg_type` | open — phase 2/3 (only needed on the Hibernate auto-DDL path) |
| 6 | Large objects via `setClob`/`setBlob` on UC's four `oid` columns (`view_definition`, `type_text`, `credential`, `routine_definition`) | pgjdbc resolves `lo_*` function OIDs through `pg_catalog.pg_proc` (absent); `Connection.createClob()` is unimplemented in pgjdbc itself | open — phase 2 decides (stream binding works today) |
| 7 | `rs.getClob()` / `getLong()` on `oid`-typed columns | pgjdbc parses values as long OIDs; `getString`/`getCharacterStream` are fine | open — narrow; phase 2 decides |

## Architectural rule: ephemeral-process emulation (decision)

The engine scales by starting ephemeral processes and is under active
development, so a PostgreSQL feature that is **not mappable to
SQLite** may be implemented **inside the ephemeral Python server
process** instead of being refused, under one hard constraint:

> **The process holds no authoritative state.** All emulated state
> lives in the same blobsql database as ordinary tables, written
> through the normal write path (write session / WAL, lease, manifest
> CAS). The server can be killed at any moment; a fresh process
> reconstructs everything from the object store. Durability and
> ephemerality are preserved exactly as for native features.

Creative mappings are explicitly allowed: binary BLOB or TEXT storage
representations for PostgreSQL types, each with its own codec
(the `serve/codecs.py` pattern); PostgreSQL functions implemented in
Python (registered per-connection or executed by intercepting the
call) with pre/post filtering around the SQLite query.

**Documentation rule:** every emulation notes its pushdown path as a
future step (register as a SQLite function, expression index,
generated column, or materialized catalog table). Emulation is the
first step, never the stated end state.

## Per-gap implementation strategies

1. **GUC parsing (gap 1).** Pure bug fix in the pgwire `SHOW`/
   `current_setting` handling: multi-word GUC names
   (`TRANSACTION ISOLATION LEVEL`) must parse; answer
   `read committed`. No emulation needed.
2. **`ALTER COLUMN TYPE` (gap 2).** Rewrite to a no-op in the SQL
   rewriter — SQLite's dynamic typing makes the type change
   semantically vacuous for value storage. *Pushdown later:* full
   table-rebuild migration if declared-type metadata must change.
3. **`ilike` (gap 3).** Rewrite `a ILIKE b` to
   `lower(a) LIKE lower(b)` in the rewriter. *Pushdown later:* a
   registered SQLite function or column collation.
4. **`FOR UPDATE` (gap 4).** Strip the clause in the rewriter. In
   Phase-1 lease mode the store-side write lease already serializes
   writers, so the locking semantic is provided by the lease, not the
   clause. *Caveat to document:* on autocommit read-only statements
   the strip is a no-op with no locking — acceptable for UC, whose
   concurrency is application-level leasing. *Pushdown later:* none
   planned (SQLite has no row locks); the lease is the mechanism.
5. **Timestamp codec (enabler, not a gap).** Add `timestamp`/
   `timestamptz` codecs to `serve/codecs.py`: creative storage
   mapping — int64 microseconds since epoch (BLOB/INTEGER) gives exact
   ordering and range comparisons; text params and binary params
   decode through the codec, results encode back per the wire format.
   *Pushdown later:* none needed — numeric storage already compares
   natively in SQLite.
6. **Large objects (gap 6).** Two-layer strategy:
   - Prefer the stream path: `setString`/`setCharacterStream` on
     `oid` columns already work; if the phase-2 spike shows Hibernate
     binds UC's `@Lob` fields through streams, no LO emulation is
     needed at all.
   - Otherwise implement the LO function surface in the ephemeral
     process: intercept `lo_create`/`lo_open`/`lo_close`/`loread`/
     `lowrite`/`lo_lseek`/`lo_tell`/`lo_unlink` calls in pgwire and
     execute them in Python against an emulated large-object table
     **in the same blobsql database** (ordinary table, normal write
     sessions — ephemerality preserved). pgjdbc's function-OID lookup
     through `pg_catalog.pg_proc` is answered by the catalog
     emulation (gap 5 work). *Pushdown later:* SQLite BLOB columns
     plus registered functions.
7. **JDBC DatabaseMetaData (gap 5).** Layered approach:
   - Complete the pg_catalog emulation as queryable relations (TEMP
     views over `sqlite_master` plus the declared-type registry, plus
     emulated `pg_proc`/`pg_constraint` rows), so pgjdbc's actual
     metadata SQL executes rather than being pattern-matched.
   - Register PG-only scalar functions in Python per connection
     (`pg_get_expr` → NULL, `pg_get_userbyid`, ...) via
     `conn.create_function` — the same pattern the MongoDB frontend
     uses for `regexp`.
   - Rewrite the `~` operator to the registered `regexp` function in
     the SQL rewriter.
   - Residual unparseable query shapes: intercept by shape in Python
     and answer from the catalog model directly (pre/post filtering),
     documented per shape. *Pushdown later:* materialize the catalog
     tables.
   - **Deployment-shape note:** this whole workstream is only needed
     if UC runs with Hibernate auto-DDL/validate. With the
     Flyway-owned schema (`bin/uc-migrate`, `hbm2ddl.auto=none`) —
     upstream's stated direction — DDL arrives as plain SQL files and
     gap 5 shrinks to whatever HikariCP/Hibernate issue at runtime.
8. **Casbin.** Unverified; expected to be simple CRUD over a
   `casbin_rule` table. Confirm DDL and statements in the phase-2
   spike; emulate in Python per the rule above if its DDL uses
   non-SQLite constructs.
9. **Binary result formats.** pgjdbc accepted the text results blobsql
   emits for every OID exercised so far. If the spike finds an OID
   where pgjdbc demands binary, implement `encode_binary` per codec
   (the framework exists). Verify, don't pre-build.

## Phase 1 as implemented

Landed in `serve/__init__.py` (GUC handling, SQL rewriter, `_run_one`
intercept, `describe`), `serve/codecs.py` (timestamp codecs) and
`serve/pgwire.py` (Describe gate, binary COPY OIDs), tested by
`tests/test_pgwire_jdbc.py` (14 tests) plus a dev-only pgjdbc 42.7.4
re-run (all phase-1 scenarios green; gaps 5-7 confirmed still open,
as scoped).

- **GUC parsing**: multi-word names normalized (`SHOW TRANSACTION
  ISOLATION LEVEL` etc.); fixed-answer table for untracked GUCs
  (isolation, timezone, server_version, standard_conforming_strings,
  client_encoding, search_path); benign SET/RESET accepted as
  documented no-ops (application_name, extra_float_digits, search_path,
  timezone, client_encoding, standard_conforming_strings) while timeout
  GUCs stay refused; `SET SESSION CHARACTERISTICS AS TRANSACTION ...`
  accepted (always read committed). `SHOW` now also answers Describe
  with a RowDescription (text column) — JDBC clients rely on it.
- **ALTER COLUMN TYPE**: intercepted in `_run_one` as a no-op returning
  the `ALTER TABLE` tag; stored values and the sqlite_master declared
  type are untouched.
- **ILIKE**: rewritten to `lower(a) LIKE lower(b)` in `rewrite_sql`
  (simple operands; complex ones fail loudly rather than misrewriting).
- **FOR UPDATE/SHARE** (incl. `NOWAIT`, `NO KEY UPDATE`, `KEY SHARE`):
  stripped to end of statement in `rewrite_sql`.
- **Timestamp codec** (`codecs.py`): storage is int64 microseconds
  since the Unix epoch (UTC) — plain SQLite INTEGER, so ordering and
  range comparisons are native numeric comparisons. Wire binary is
  PostgreSQL's int64 µs since 2000-01-01 (epoch translation in the
  codec); text is PostgreSQL's format with lenient parsing (ISO shapes,
  `Z`, ±HH[:MM] offsets, date-only). `timestamp` values are read/written
  as UTC (documented simplification vs the session TimeZone). Lenient
  TEXT storage (SQL literals) normalizes on the way out, like uuid.
  Declared OIDs 1114/1184 are now wire-safe (emitted for timestamp
  columns; date 1082 still falls back to value inference), and binary
  COPY supports timestamp/timestamptz columns.

## Deployment shape (decision)

- **Schema:** Flyway-owned (`bin/uc-migrate` against the blobsql
  database, `hbm2ddl.auto=none` in `hibernate.properties`). Rationale:
  avoids the DatabaseMetaData emulation for schema management; the V1
  baseline already applies 27/27 through pgwire today.
- **Write mode:** Phase-1 lease mode (`serve` without `--wal`).
  Writers serialize on the store-side lease; HikariCP's connection
  pool gives scaled reads and queued writes; `FOR UPDATE` semantics
  come from the lease. WAL mode's optimistic 40001 retries do not fit
  Hibernate's error handling.
- **Auth:** SCRAM-SHA-256 (pgjdbc supports it; UC supplies user/
  password in the JDBC URL). `sslmode=disable` in the URL (blobsql
  refuses SSL requests and continues plain).

## Phased plan

| Phase | Scope | Exit criteria | Status |
|---|---|---|---|
| 0 — evaluation | real pgjdbc probes, UC migration SQL executed, gap list verified | gap list + strategies agreed | **done** (this document) |
| 1 — small fixes | gaps 1-4 (GUC parsing, ALTER COLUMN TYPE no-op, ilike rewrite, FOR UPDATE strip) + timestamp/timestamptz codec; regression tests replicating the pgjdbc probes | probe scenarios pass as repo tests AND through real pgjdbc | **done** (tests/test_pgwire_jdbc.py, 14 tests; pgjdbc re-run: isolation=read committed, V1 27/27 + V2 OK, ilike OK, FOR UPDATE OK, timestamp roundtrip exact) |
| 2 — real server spike | run the unmodified UC server against a `fs://` blobsql backend; capture startup/runtime SQL (Hibernate LOB binder choice, Casbin DDL, HikariCP behavior, migrate runner); fix iteratively per the architectural rule | UC server starts, schema migrates, basic catalog operations (create catalog/schema/table, list) work through the REST API | next |
| 3 — emulation depth | whatever phase 2 proves necessary: LO function surface, catalog/metadata completion, Casbin fixes — each as Python-side emulation with pushdown noted | UC integration suite (`dev/run-tests.py`) passes against blobsql | open |
| 4 — durability proof | kill -9 the server mid-workload; restart; UC sees consistent state reconstructed from the object store | ephemerality preserved under the emulation rule | open |

## Risks

1. **Hibernate binder choices** (LOB streams vs `setClob`) — unknown
   until phase 2; both paths have a strategy.
2. **Metadata query depth** — pgjdbc's catalog SQL is version-specific;
   the layered approach (queryable catalog + Python functions +
   shape interception) bounds the work, but phase 2 may reveal more
   shapes.
3. **Upstream drift** — UC OSS schema management is actively changing
   (Flyway stack in flight); pin the evaluated upstream commit in
   phase 2 and re-verify on upgrade.
4. **Concurrent write bursts** — Phase-1 lease queueing can surface
   lock-wait errors (55P03) under write-heavy load; UC's workload is
   read-heavy metadata, and `lease_wait` is tunable.
