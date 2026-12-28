# Implementation plan — next phases

The ordered backlog, written as the plan for the next implementation
phases. Current state: the PostgreSQL wire interface (pgwire) is shipped
and documented ([pgwire-interface.md](pgwire-interface.md)), CI is green on
Python 3.13, and the single-writer server process is accepted as the
operating mode for now.

## Phase N1 — fs:// emulator atomicity fix

**Problem (confirmed root cause):** the `FileSystemBackend` emulator's
concurrency semantics differ from real object stores — the "current
version" pointer file is written non-atomically and read unlocked, so
concurrent readers see torn pointers (spurious `NotFound`, stale reads).
This is the confirmed root cause of the intermittently failing
multi-writer WAL tests, which are currently quarantined
(`multiwriter_flaky`, deselected in CI). Full analysis, evidence, and a
reproduction snippet: [fs-backend-concurrency.md](fs-backend-concurrency.md).

**Work:**

1. Write the `current` pointer atomically (temp file + `os.replace`) in
   `FileSystemBackend.put()` and `delete()` — lock-free readers then
   always see a complete old-or-new pointer, matching S3 semantics.
2. Optionally make `list()` derive data and version_id from the same
   version (read the pointer, then the versioned data file); review the
   per-instance version-id counter (two instances on one root can mint
   overlapping ids).
3. Validate: re-run the concurrency stress test (repro snippet in
   fs-backend-concurrency.md), then run the two quarantined WAL tests
   ~20 times.
4. If stable: lift the quarantine — remove the `multiwriter_flaky` marker
   (pyproject.toml, tests/test_wal.py) and the CI deselection
   (.github/workflows/tests.yml); update fs-backend-concurrency.md.

## Phase N2 — WAL-based write process through `serve`

**Deferred by decision:** the single-writer server process is accepted
as-is for now; this phase is the future implementation of non-serialized
multi-writer concurrency through the wire protocol.

**Work:**

1. Wire WAL-mode appends (`wal=True` — no lease, create-if-absent seq
   allocation) into the serve write path, plus the applier story
   (serverless `apply_wal` ticks) so committed-through-the-wire writes are
   folded in.
2. Tablespace-aware leasing and lease-wait tuning; expose `lease_wait`
   and the explicit-transaction lease TTL as serve options.
3. More extensive multi-writer testing, including a permanent repo test.
   Note: lease-serialized multi-writer through the wire is already
   verified (within one server process and across two server processes on
   the same store, no lost updates, ground truth read from the store) —
   this phase is about *non-serialized* concurrency. Mind the fs://
   emulator noise until Phase N1 lands.

## Phase N3 — Saman Lakebase redesign on blobsql (P4)

**Work:**

1. Instance lifecycle through the blobsql API: create a container per
   lakebase instance, fork branches individually with `copy_database`
   (copy-on-write), delete/cleanup.
2. Synced tables become plain tables; catalog registration becomes
   DuckDB `ATTACH ... (TYPE postgres)` (verified working over trust and
   SCRAM-SHA-256 with DuckDB 2.0.1); console operations become wire SQL.
3. Compatibility suite in Saman covering the supported-functionality list
   in [pgwire-interface.md](pgwire-interface.md).
4. Deployment shape: the single-machine control plane launches
   `blobsql serve` with a config file (`instances`, `users`, `cache` keys)
   — ephemeral, startup-injected configuration; the server holds no
   authoritative state.

## Completed (for context)

- PostgreSQL wire interface phases 1–3: simple + extended query
  protocols, explicit transactions, COPY IN/OUT (text + binary), catalog
  emulation subset, SQL rewrites, SCRAM-SHA-256 auth, CONNECT grants,
  instance/branch routing (`instance` → container's main database,
  `instance/branch` → branch database; instance = container, branch =
  database within it, no cross-instance branching).
- Verified clients: psycopg3 3.3.11 and DuckDB 2.0.1 (ATTACH over trust
  and SCRAM); multi-writer through the wire verified (lease-serialized,
  within and across server processes, no lost updates).
- CI on Python 3.13 (Saman's version); documentation: pgwire-interface.md,
  fs-backend-concurrency.md, this plan.
