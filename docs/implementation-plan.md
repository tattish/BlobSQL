# Implementation plan — next phases

The ordered backlog, written as the plan for the next implementation
phases. Current state: the PostgreSQL wire interface (pgwire) is shipped
and documented ([pgwire-interface.md](pgwire-interface.md)), including
WAL-mode writes through the wire (`serve --wal`) with a background
applier and an applier-side consistency guard on folding; CI is green on
Python 3.13 with the full suite (no deselected tests); the fs://
emulator's pointer tearing is fixed and the multi-writer WAL quarantine
is lifted.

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
3. **Synchronous confirmation mode for WAL (full sync).** Closes the
   residual window left by the N3 guard: a writer whose pair-check
   passes can still be tombstoned later by a cross-process applier. The
   design makes the manifest CAS the linearization point — the writer
   confirms its entry into a new `wal_confirmed` ring before returning
   success, and the applier and readers fold only confirmed entries.
   Cost: one extra conditional manifest write per commit (batchable via
   group confirmation). Full design: [wal-sync-mode.md](wal-sync-mode.md).
4. **Windowed WAL audit after folding.** A post-fold verification pass
   over the ring window (newest 1024 applied/skipped pairs + pending
   tail): checks unaccounted processed entries, GC survivors, and
   tombstone rate; with store versioning enabled, also detects
   retract-after-fold and dropped-and-deleted entries (recoverable from
   retained blob versions). Much of the live-blob repair already exists
   as `apply_wal`'s stranded-entry pass and eager GC — the audit
   formalizes them as checked invariants. Full design:
   [wal-audit.md](wal-audit.md).
5. **fs:// emulator remaining differences** (lower risk): per-instance
   version-id counters can collide across two instances on one root;
   `list()` etag/version_id pairing. See
   [fs-backend-concurrency.md](fs-backend-concurrency.md).
6. **Lease-wait tuning as serve options** — done (`--lease-wait`,
   `--tx-lease-ttl`); further tuning (per-database overrides) if needed.
7. **Further dialects** (e.g. a MongoDB wire protocol frontend) on the
   dialect-agnostic serve core.

## Building hosted, branchable database offerings

Integrating projects implement their changes on their own side, pointing
at this repository. The capability they build on — instance = own
container, branch = database within it (copy-on-write fork), timepoint
reads, wire routing (`instance` / `instance/branch`), per-branch access
grants — is documented in
[instances-and-branching.md](instances-and-branching.md); the wire-facing
subset is in [pgwire-interface.md](pgwire-interface.md).

## Completed (for context)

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
