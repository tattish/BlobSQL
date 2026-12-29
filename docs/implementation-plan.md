# Implementation plan — next phases

The ordered backlog, written as the plan for the next implementation
phases. Current state: the PostgreSQL wire interface (pgwire) is shipped
and documented ([pgwire-interface.md](pgwire-interface.md)), including
WAL-mode writes through the wire (`serve --wal`) with a background
applier, an applier-side consistency guard on folding, an opt-in
full-sync mode (`serve --wal-sync`) that acks only after fold, and
per-request consistency through the wire via the `synchronous_commit` GUC
(PostgreSQL semantics; the full write path and all consistency settings
are documented in [write-path-consistency.md](write-path-consistency.md));
CI is green on Python 3.13 with the full suite (no deselected tests); the
fs:// emulator's pointer tearing is fixed and the multi-writer WAL
quarantine is lifted. The reproduced ring-aging silent-loss bug (async
mode, tails larger than the ring bound) is fixed via chain-anchored
guard evidence, and deep chains no longer hit the recursion limit.

## Backlog (unordered, future phases)

1. **Real-provider storage tests (AWS S3, Azure Blob, GCS).** The default
   suite validates the wire-format backends against in-process dev servers
   and published signing vectors only. Opt-in tests against real services
   are implemented but dormant: `tests/test_real_providers.py` (marker
   `real_provider`, skipped unless `BLOBSQL_TEST_S3_STORE` /
   `BLOBSQL_TEST_AZ_STORE` / `BLOBSQL_TEST_GS_STORE` hold full store URIs)
   and the manually-dispatched `real-providers` GitHub Actions workflow
   (`.github/workflows/real-providers.yml`), which maps repository secrets
   to those variables — configured providers run, unconfigured ones skip.
   Remaining action: configure the secrets on dedicated test
   buckets/containers and dispatch the workflow. Safety: targets holding
   non-test data are refused. Tracked in the GitHub issue "Real-provider
   storage tests (AWS S3, Azure Blob, GCS)".
2. **Tablespace-aware leasing through the wire.** Phase-1 serve sessions
   currently lease all domains; the engine supports restricting a session
   to the tables it touches (`WriteSession(tables=...)`). Inferring the
   touched tables from arbitrary client SQL is the open design question.
3. **Windowed WAL audit after folding.** A post-fold verification pass
   over the ring window (newest 1024 applied/skipped pairs + pending
   tail): checks unaccounted processed entries, GC survivors, and
   tombstone rate; with store versioning enabled, also detects
   retract-after-fold and dropped-and-deleted entries (recoverable from
   retained blob versions). Much of the live-blob repair already exists
   as `apply_wal`'s stranded-entry pass and eager GC — the audit
   formalizes them as checked invariants. Full design:
   [wal-audit.md](wal-audit.md).
4. **fs:// emulator remaining differences** (lower risk): per-instance
   version-id counters can collide across two instances on one root;
   `list()` etag/version_id pairing; `list()` reads+md5-hashes every
   file per call (O(n²) WAL append scans on the emulator). See
   [fs-backend-concurrency.md](fs-backend-concurrency.md).
5. **Lease-wait tuning as serve options** — done (`--lease-wait`,
   `--tx-lease-ttl`); further tuning (per-database overrides) if needed.
6. **Further dialects** on the dialect-agnostic serve core — the
   MongoDB wire protocol frontend is done (phases 0-4: CRUD, query
   depth, aggregation subset, indexes + admin commands; see
   [mongodb-wire.md](mongodb-wire.md) and the user-facing
   [mongodb-commands.md](mongodb-commands.md)); further dialects
   remain open.

## Building hosted, branchable database offerings

Integrating projects implement their changes on their own side, pointing
at this repository. The capability they build on — instance = own
container, branch = database within it (copy-on-write fork), timepoint
reads, wire routing (`instance` / `instance/branch`), per-branch access
grants — is documented in
[instances-and-branching.md](instances-and-branching.md); the wire-facing
subset is in [pgwire-interface.md](pgwire-interface.md).

## Completed (for context)

- **Delta Lake importer, one table at a time (`DeltaImporter` /
  `blobsql import-delta`)** — mirrors `DeltaExporter`: reads a
  single-table delta directory (standard Spark layout or a
  `--tables <one>` export), decodes the active Parquet part files and
  loads the rows in ONE write session (lease held for the whole load =
  fencing; readers see the load atomically at commit; mid-load failure
  aborts with nothing committed). File selection handles both log
  styles: blobsql exporter logs accumulate full-snapshot generations
  append-only, so the importer loads the newest generation only;
  standard Spark logs use the active-set semantics (adds minus
  removes). Multi-table exporter output is refused with a clear error;
  `--append` appends to a schema-matching existing table; `--source`
  reads from a different store. The Parquet reader gained SNAPPY page
  decoding via our own `snappy.py` (Spark's default codec) and now
  raises on unknown codecs instead of mis-decoding. Verified by 7 new
  tests x 4 backends in `tests/test_delta.py` (round-trip, latest-
  generation semantics, append rules, multi-table refusal, unknown
  prefix, and a real pyarrow Snappy fixture in a hand-built standard
  Spark layout), plus a CLI smoke test. Full suite 429 passed,
  3 skipped. Design context: [bulk-load.md](bulk-load.md).
- **Typing phase, slice 1: declared-type OIDs + the uuid (blob16) codec.**
  Result-column OIDs now come from the source columns' declared types
  where the statement shape is resolvable (simple single-table SELECTs:
  `*`, column refs, aliases, qualified names — resolved against PRAGMA
  table_info with a quote/paren-aware analyzer), with value inference as
  the per-column fallback for expressions, joins, subqueries and CTEs.
  Empty result sets and NULL-first rows report the declared type instead
  of text. Special-type codecs live in `src/blobsql/serve/codecs.py`
  (one codec per type, consulted on the parameter and result paths
  before the inline scalar handling). First codec: **uuid** (OID 2950,
  storage blob16) — text params (hyphenated/plain/braced/urn, any case)
  and binary params (16 bytes) decode to a 16-byte BLOB; results encode
  to canonical text (and 16 raw bytes in binary COPY); invalid input is
  22P02; DDL passes `uuid` through and the catalog (`pg_type`,
  `pg_attribute.atttypid`, `information_schema.columns.data_type`)
  reports it. Caveat documented: SQL-literal uuid writes store as TEXT
  (normalized on read, but not WHERE-equal to blob16) — use bind
  parameters. Agreed direction for later codecs: `numeric` accepts the
  full pgwire range but maps to SQLite's representable range with a
  warning at creation; each further special type gets its own codec.
  Declared OIDs are gated to wire-safe types (bool/int/float/text/
  bytea/numeric/uuid — those the frontend encodes correctly); date/
  timestamp/timestamptz declarations fall back to value inference until
  their codecs land. Bool results encode as PG `t`/`f` text (and one
  byte binary), in DataRows and both COPY formats. Vector/ANN search
  deliberately parked (pure-Python-only decision
  recorded; revisit when needed). Verified by 12 new tests in
  `tests/test_pgwire_types.py`; full suite 379 passed, 3 skipped.
- **Per-request consistency through the wire (`synchronous_commit` GUC).**
  `SET`/`SET LOCAL`/`SET SESSION`/`SHOW`/`RESET` for `synchronous_commit`
  with PostgreSQL semantics (bare SET in a transaction = LOCAL; SET LOCAL
  outside a transaction = no-op; the value is read at COMMIT time; the
  connection default derives from `--wal-sync`: `remote_apply`, else
  `on`). Mapping: WAL mode — `off`/`local` → `eventual`, `on`/
  `remote_write` → `strong`, `remote_apply` → `folded`; Phase 1 —
  `off`/`local` → `eventual`, everything else → `strong` (Phase-1 commits
  are manifest CAS, folded by construction). All wire write paths
  (autocommit batches, COPY, explicit-transaction COMMIT) take their
  consistency from the connection's current GUC value; invalid values and
  unknown parameters are `22023`, malformed SET syntax `42601`. SET/SHOW/
  RESET are dispatched before the SQL rewrites so simple-protocol batches
  cannot bypass them. The full write path × consistency matrix, ack
  points, failure mechanisms, and monitoring are documented in
  [write-path-consistency.md](write-path-consistency.md). Verified by 6
  new tests in `tests/test_serve_wal.py` (17 total); full suite 367
  passed; concurrent-test stability loops 10/10 clean.
- **Guard-history fix (chain-anchored base validation) + iterative
  resolve_blocks.** The ring-aging silent-loss bug (reproduced: 2100-entry
  tail, 100 silent losses in async mode) is fixed at the root: every fold
  now records its (wal_seq, wal_writer) provenance on the chain entry
  (manifest WAL extension section, "sources"), and the guard's membership
  check evaluates base pairs against ring + chain provenance + current-pass
  folds — so folds that aged out of the bounded ring remain verifiable.
  The redundant extras check (c) was dropped (provably implied by the
  position and membership checks). `resolve_blocks` was rewritten
  iteratively: the recursive version hit Python's recursion limit at chain
  depth ~1000, which both crashed deep-chain deployments and masked the
  ring-aging scenario at exactly those depths. Verified end-to-end: the
  original repro now folds all 2100 entries with zero tombstones at the
  default recursion limit. Evidence horizon note: compaction retires old
  chain entries, shrinking verifiable history — base pairs referencing
  retired folds are rejected (safe direction; writers retry).
- **Configurable applier/compact lease TTL + tombstone monitoring.**
  `apply_wal(lease_ttl=...)`, `compact_database(lease_ttl=...)`,
  `WalApplier(lease_ttl=...)`, CLI `--lease-ttl` (apply/compact) and
  `--wal-apply-lease-ttl` (serve) — the applier lease was previously
  hardcoded at 300 s, bounding crash-failover downtime. Monitoring: a
  cumulative `wal_skipped_total` counter in the manifest (the ring is
  bounded), returned as `skipped_total` by `apply_wal`, and per-tick
  `skipped` in `WalApplier.tick()` stats — the tombstone-rate smoke
  signal for guard rejections.
- **Full-sync WAL mode (wait-for-fold).** `serve --wal-sync` /
  `WriteSession(consistency="folded")`: a write returns success only
  after its own entry is folded into the manifest (pair in the applied
  ring), via self-apply + poll with tombstone/timeout classification.
  Success ⇒ folded ⇒ permanent, closing the append-to-fold silent-loss
  window (both the multi-writer residual and the reproduced ring-aging
  loss become visible, retryable errors). The originally designed
  confirm-CAS variant (`wal_confirmed` ring) was analyzed and rejected:
  confirmation precedes the fold, so the guard can still tombstone a
  confirmed entry after the ack. Design + verdict:
  [wal-sync-mode.md](wal-sync-mode.md).
- **Phase N3 — consistency-based WAL folding guard (backlog item 3).**
  WAL entries now carry their base description (`base_cutoff` = manifest
  wal_seq at snapshot, `base_pending` = pending [seq, writer] pairs at
  snapshot). The applier (`apply_wal`) validates each entry before
  folding: the fold position must match the entry's base version, every
  base-pending pair must still be in the applied ring, and no
  same-seq replacement may have been folded in between. A failing entry
  is tombstoned into a new bounded manifest ring `wal_skipped` (same CAS
  commit, never folded, wal_seq advances past it); readers, writers, and
  the pending-set computation all filter skipped pairs. Writers
  classify their own pair against both rings: found in the applied ring
  → success (guard-approved fold); found in the skipped ring → delete +
  `WalSnapshotStale` (retry with a fresh snapshot); the post-PUT check
  also consults the skipped ring (`WalBaseRejected`, translated to
  `WalSnapshotStale` at the writer). Legacy entries without base fields
  fold unguarded (backward compatible). Residual, documented not closed:
  a writer whose pair-check passes can still be tombstoned later by a
  cross-process applier in a triple-coincidence window — an asynchronous
  protocol cannot fully close this without synchronous confirmation.
  Ring-bound (1024) aging edges are accepted, preferring the safe
  direction. Also established during investigation: the original CBS
  predecessor had no WAL at all (lease → local SQLite → block upload →
  atomic manifest CAS); the fold-consistency problem was introduced by
  blobsql's Phase-2 WAL, and blob version ids alone cannot reconstruct
  the pending set at snapshot time — hence entries carry their base
  description. Verified by 9 new tests in `tests/test_wal.py`; full
  suite 347 passed; concurrent-writer stability loops 20/20 and 15/15
  clean.
- **Phase N1 — fs:// emulator atomicity fix.** The `current` pointer is
  written atomically (temp file + `os.replace`) in `FileSystemBackend
  .put()`/`delete()`; lock-free readers see a complete old-or-new pointer.
  The previously quarantined multi-writer WAL tests passed 40 consecutive
  runs; the `multiwriter_flaky` marker, the CI deselection, and the
  quarantine comments are removed. Details:
  [fs-backend-concurrency.md](fs-backend-concurrency.md).
- **Phase N2 — WAL-based write process through `serve`.** `blobsql serve
  --wal` switches the wire write paths to WAL-mode appends (delta entries
  against the effective-state snapshot; no lease, no manifest CAS):
  autocommit writes and COPY retry snapshot races internally (bounded by
  `--wal-max-retries`); explicit transactions commit optimistically and
  fail with SQLSTATE 40001 when a COMMIT races a concurrent writer (the
  client retries the whole transaction, as in PostgreSQL). A background
  applier thread (`WalApplier`, `--wal-apply-interval`) folds pending
  entries into the manifest; readers see pending writes immediately via
  WAL-tail folding. Also landed with it, as prerequisites found during
  multi-writer verification: the staleness check is now aware of the
  manifest's applied ring (an applier folding entries between a writer's
  append and its check is no longer invisible — previously this caused
  both missed conflicts and spurious retraction of already-durable writes
  followed by duplicating retries), and the append + check + retract runs
  as one critical section under the container lock. Verified by
  `tests/test_serve_wal.py` (8 tests), including 8 concurrent wire writers
  with ground truth read from the store, stable over 15 consecutive runs.
- **WAL staleness-check hardening (engine).** See N2 above; benefits the
  CLI `--wal` path equally.
- PostgreSQL wire interface phases 1–3: simple + extended query
  protocols, explicit transactions, COPY IN/OUT (text + binary), catalog
  emulation subset, SQL rewrites, SCRAM-SHA-256 auth, CONNECT grants,
  instance/branch routing (`instance` → container's main database,
  `instance/branch` → branch database; instance = container, branch =
  database within it, no cross-instance branching).
- Verified clients: psycopg3 3.3.11 and DuckDB 2.0.1 (ATTACH over trust
  and SCRAM); multi-writer through the wire verified (lease-serialized
  Phase 1, within and across server processes, no lost updates;
  non-serialized WAL mode, within one server process with the background
  applier, no lost updates).
- CI on Python 3.13, full suite, no deselected tests; documentation:
  pgwire-interface.md, fs-backend-concurrency.md,
  instances-and-branching.md, this plan.
