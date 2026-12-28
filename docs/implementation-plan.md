# Implementation plan — next phases

The ordered backlog, written as the plan for the next implementation
phases. Current state: the PostgreSQL wire interface (pgwire) is shipped
and documented ([pgwire-interface.md](pgwire-interface.md)), including
WAL-mode writes through the wire (`serve --wal`) with a background
applier; CI is green on Python 3.13 with the full suite (no deselected
tests); the fs:// emulator's pointer tearing is fixed and the
multi-writer WAL quarantine is lifted.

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
3. **Cross-process applier hardening.** The WAL append + staleness check +
   retract runs as one critical section under the container lock, which
   `apply_wal` holds for its whole run — so an in-process applier cannot
   fold an entry in that window. A *cross-process* applier (cron
   `blobsql apply`, a second server) does not share the lock; the
   ring-aware staleness check detects its folds, but the narrow
   append→check window remains. Closing it fully needs an applier-side
   guard (e.g. validating each entry's `base_version` against the fold
   position before folding).
4. **fs:// emulator remaining differences** (lower risk): per-instance
   version-id counters can collide across two instances on one root;
   `list()` etag/version_id pairing. See
   [fs-backend-concurrency.md](fs-backend-concurrency.md).
5. **Lease-wait tuning as serve options** — done (`--lease-wait`,
   `--tx-lease-ttl`); further tuning (per-database overrides) if needed.
6. **Further dialects** (e.g. a MongoDB wire protocol frontend) on the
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
