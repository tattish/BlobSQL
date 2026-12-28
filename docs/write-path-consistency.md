# Write path and consistency settings

How a write travels from client to durable storage, where each consistency
level acknowledges, what "success" guarantees at each ack point, and how the
settings are exposed (Python API, CLI, and the PostgreSQL wire protocol).

Two write modes exist, and three consistency levels apply differently to
each. This doc is the reference; the designs behind the WAL-specific
mechanisms are in [wal-sync-mode.md](wal-sync-mode.md) (full-sync) and the
backlog in [implementation-plan.md](implementation-plan.md).

## The two write modes

**Phase 1 (lease + manifest CAS)** — the default. The writer takes a
store-side lease on the database's domains (create-if-absent PUT with a TTL,
renewed by CAS on a token), applies the statements to a local SQLite working
copy, uploads the changed blocks (content-addressed, routed to their owning
domains), and commits the manifest with an ETag compare-and-swap
(`If-Match`). The CAS either lands entirely or not at all. Competing writers
serialize on the lease (poll every 0.5 s, up to `lease_wait`, then fail with
`55P03`).

**Phase 2 (WAL mode, `wal=True` / `serve --wal`)** — high-throughput
concurrent writes. The writer takes **no lease** and never touches the
manifest directly: it snapshots the effective state (committed tip + pending
WAL tail, under the container lock), applies statements to a local working
copy, uploads changed blocks, and appends one WAL entry
(`_wal/<db>/<seq:020d>.json`, create-if-absent PUT — the seq-only key makes
seq allocation atomic across processes). A serverless applier (`apply_wal`)
folds pending entries into the manifest in batches with one CAS commit.
Readers fold the pending tail in-memory, so a committed write is visible to
the next read immediately, before any applier runs.

Do not run Phase-1 and WAL writers against the same database concurrently
(WAL sessions take no lease, so the Phase-1 lease does not serialize them).
Sequential interop is supported and tested.

## The full write path, step by step

### Phase 1

```
lease acquire (create-if-absent, TTL, CAS renewal)
  → local SQLite working copy (statements applied)
  → block upload (content-addressed PUTs, per-domain placement)
  → manifest CAS commit (If-Match: <etag>; losers re-poll and retry)
  → [strong only] read-back: fresh manifest poll until own tip visible,
      own blocks re-read from storage bypassing the cache
  → lease release
```

The manifest CAS **is** the durability point: a successful commit is already
atomic, durable, and visible to every subsequent poll. The consistency
levels in Phase 1 therefore only control the **read-back wait** after the
CAS, not whether the write lands.

### Phase 2 (WAL)

```
snapshot effective state (container lock held)
  → local SQLite working copy
  → block upload (content-addressed PUTs)
  → WAL entry append (create-if-absent PUT on _wal/<db>/<seq>.json)
  → post-append staleness check (same critical section, container lock):
      ring-aware — detects entries folded by an applier between snapshot
      and append, and entries from the snapshot that vanished unfolded
  → ack point depends on the consistency level (below)
```

The applier (`apply_wal`, also `WalApplier` in `serve --wal` and the
`blobsql apply` CLI) is an ephemeral, lease-holding job:

```
applier lease + container lock for the whole run
  → list pending entries (seq > wal_seq, plus stranded repair)
  → per entry, the consistency guard validates its base description
      (base_cutoff / base_pending captured at snapshot time) against the
      fold position, the applied ring, chain provenance, and same-seq
      replacements
  → batch fold with ONE manifest CAS commit; each fold records its
      (wal_seq, wal_writer) provenance on the chain entry ("sources")
  → rejected entries are tombstoned into the bounded wal_skipped ring
      (same CAS commit; never folded; wal_seq advances past them)
  → eager GC of the batch's entry blobs (applied and tombstoned)
```

A folded entry lives in the append-only manifest chain and can never be
tombstoned — tombstones apply only to pending entries. This is the
property the `folded` level relies on.

## Consistency levels and their ack points

`WriteSession(consistency=...)` accepts `"eventual"` (engine default),
`"strong"`, and `"folded"` (WAL only). What "commit returned success"
means at each level:

| Mode | Level | Ack point | Guarantee at ack | Residual risk after ack |
|---|---|---|---|---|
| Phase 1 | `eventual` | manifest CAS returns | Commit landed atomically; durable and visible to any fresh poll | None — the CAS is the durability point. No read-back verification, so a storage-layer anomaly would not be detected by the writer | 
| Phase 1 | `strong` | CAS + read-back | As above, plus: a fresh poll sees the commit and the writer's own blocks re-read from storage verify (content md5) | None |
| Phase 1 | `folded` | n/a | Every Phase-1 commit is already a manifest CAS — "folded by construction". The wire GUC maps `remote_apply` to `strong` here | None |
| WAL | `eventual` | append PUT + post-append staleness check | The entry blob is durable (create-if-absent landed) and was consistent with the snapshot at check time; readers see it via tail folding | The applier's guard re-validates at **fold** time, later. A later base change (multi-writer retraction) can tombstone the entry **after** the ack — silent loss. See "Failure mechanisms" |
| WAL | `strong` | append + read-back of own entry and own blocks from storage | As `eventual`, plus the entry and blocks are verified readable from storage (bypassing cache) | Same as `eventual`: the guard can still tombstone later. `strong` verifies durability of the append, not the fold |
| WAL | `folded` | own `(seq, writer)` pair appears in the manifest's **applied ring** | Success ⇒ folded ⇒ permanent. A folded entry can never be tombstoned | None for this entry. Cost: one fold pass of latency per commit (concurrent waiters share apply runs — group commit) |

### The `folded` wait protocol (WAL)

1. Self-apply: run one `apply_wal` tick immediately (folds our own entry in
   the common case; lease contention just means another applier is running).
2. Poll the manifest every 50 ms, classifying our pair:
   - in `wal_applied` → **success** (guard-approved fold, permanent);
   - in `wal_skipped` → delete our entry blob, raise `WalSnapshotStale`
     (retryable; surfaces as SQLSTATE `40001` through the wire);
   - `seq <= wal_seq` with the pair in neither ring (aged out of both
     bounded rings, or stranded) → one repair pass, re-classify; still
     ambiguous → `WriteConflict` (never guess);
   - still pending at the deadline (`wal_fold_timeout`, default 30 s) →
     retract (safe: `seq > wal_seq` means definitely unprocessed) and raise
     `WriteConflict`.
3. Every ~10th poll retries the self-apply, so a waiter that lost the first
   lease race still gets folded promptly.

A late fold after the timeout retract is the usual at-least-once duplicate
risk, as with any crash window — clients retry and must tolerate duplicates
(or use idempotent writes).

## Failure mechanisms (what can go wrong, and what each level does about it)

1. **Multi-writer base retraction (legitimate guard rejection).** A WAL
   delta entry is valid only against the base it snapshotted. If another
   writer's entries folded in between retract that base, the guard
   correctly tombstones our entry at fold time. With `eventual`/`strong`
   the writer already acked — **silent loss**. With `folded` the waiter
   sees its pair in `wal_skipped` and gets a retryable error. This is the
   residual the full-sync mode exists to close; single-writer deployments
   never trigger it.
2. **Ring-aging false tombstone — FIXED.** The applied/skipped rings are
   bounded (newest 1024 pairs each). A tail larger than the ring bound aged
   base pairs out of the ring, and the guard falsely tombstoned valid
   entries (reproduced: 2100-entry tail, 100 silent losses in async mode).
   Fixed by chain-anchored evidence: every fold records its provenance on
   the chain entry, and the guard checks ring + chain provenance +
   current-pass folds. Compaction retires old chain entries, which shrinks
   the evidence horizon — affected base pairs are then **rejected** (safe
   direction; writers retry), never silently mis-folded.
3. **The append-to-check window (cross-process applier).** The append +
   check + retract runs as one critical section under the container lock,
   which `apply_wal` holds for its whole run — so an **in-process** applier
   cannot fold our entry in that window. A **cross-process** applier does
   not share the lock; the ring-aware check detects its folds (a folded
   entry is never mistaken for a retraction), but the window is not fully
   closed — this is backlog. `folded` mode does not depend on this window
   at all: it waits for the fold itself.
4. **Stranded entries.** An entry with `seq <= wal_seq` whose pair is in
   neither ring (e.g. applier crashed mid-batch) is re-folded guard-checked
   by the next apply run's repair pass. `folded` waiters hit this
classification and trigger the repair pass themselves.

Operational rules that follow:

- **Do not mix sync (`folded`) and async WAL writers on the same
  database.** Async writers can build tails that age rings and cause
  legitimate guard rejections; their tombstones surface as visible errors
  to sync waiters, but the async writers themselves keep the silent-loss
  risk of mechanism 1.
- **Do not mix Phase-1 and WAL writers on the same database
  concurrently** (no shared lease).
- Run `blobsql compact` periodically: every committed write appends one
  chain entry (delta-mode usage), and compaction also retires old chain
  entries (see the evidence-horizon note in mechanism 2).

## Settings and where they live

### Python API

```python
from blobsql.writer import WriteSession
with WriteSession(container, "app.db", wal=True, delta=True,
                  consistency="folded", wal_fold_timeout=30.0) as s:
    ...
```

`consistency` ∈ `"eventual"` (default), `"strong"`, `"folded"` (requires
`wal=True`). Phase-1 sessions accept `"eventual"`/`"strong"`.

### CLI

`blobsql write --consistency eventual|strong` (default `eventual`).
`blobsql apply --lease-ttl SECONDS`, `blobsql compact --lease-ttl SECONDS`.
The `folded` level is not exposed on `blobsql write`; use the Python API or
the wire protocol.

### PostgreSQL wire protocol — the `synchronous_commit` GUC

The consistency level is tunable **per request** through the standard
PostgreSQL parameter, with PostgreSQL spelling and semantics:

| `synchronous_commit` value | WAL mode (`serve --wal`) | Phase 1 (default) |
|---|---|---|
| `off`, `local` | `eventual` — ack after append + check | `eventual` — ack after CAS, no read-back |
| `on`, `remote_write` | `strong` — ack after entry read-back | `strong` — ack after CAS + read-back |
| `remote_apply` | `folded` — ack only after fold | `strong` (already folded by construction) |

Semantics (as in PostgreSQL):

- `SET synchronous_commit = ...` outside a transaction sets the **session**
  default; inside a transaction a bare `SET` behaves like `SET LOCAL`.
- `SET LOCAL ...` inside a transaction scopes the value to that
  transaction's COMMIT; outside a transaction it is a no-op.
- `SET SESSION ...` is session-wide. `RESET` restores the default.
- The value is **read at COMMIT time**: `SET LOCAL` inside a transaction
  controls that transaction's commit consistency.
- `SHOW synchronous_commit` reports the effective value (the SET LOCAL
  override when in a transaction).
- The connection default derives from the server flag: `--wal-sync` sets
  it to `remote_apply`; otherwise `on`.
- Unknown parameter names and invalid values are rejected with SQLSTATE
  `22023`; malformed `SET` syntax with `42601`.

Examples:

```sql
-- one critical commit waits for the fold, the session stays async
BEGIN;
SET LOCAL synchronous_commit = remote_apply;
INSERT INTO orders ...;
COMMIT;   -- acked only after the entry is folded into the manifest

-- session-wide default for a connection pool
SET synchronous_commit = off;   -- lowest latency, see residual risks above
```

Server flags that interact with the GUC:

| Flag | Default | Meaning |
|---|---|---|
| `--wal-sync` | off | connection default `synchronous_commit = remote_apply` |
| `--wal-sync-timeout SECONDS` | 30 | fold-wait deadline (`wal_fold_timeout`) |
| `--wal-apply-interval SECONDS` | 2 | background applier tick (0 = none; drive with `blobsql apply`) |
| `--wal-apply-lease-ttl SECONDS` | 300 | applier lease TTL; bounds how long a crashed applier blocks folding |
| `--wal-max-retries N` | 10 | internal retries of an autocommit write losing the snapshot race (then `40001`) |
| `--wal-self-apply N` | — | opportunistic self-apply threshold (pending entries) |
| `--lease-wait SECONDS` | 60 | Phase-1 lease wait before `55P03` |
| `--tx-lease-ttl SECONDS` | 3600 | lease TTL for an explicit transaction's whole BEGIN..COMMIT span |

Engine-level constants: applied/skipped rings hold the newest 1024
`(seq, writer)` pairs each; the fold-wait poll interval is 50 ms.

## Monitoring

- `blobsql apply` output carries `skipped` (per-tick guard rejections) and
  `skipped_total` (cumulative counter in the manifest — the ring is
  bounded, so this is the true total). `WalApplier.tick()` stats carry
  per-tick `skipped`.
- A sustained nonzero `skipped` rate is the smoke signal that bases are
  going stale under the workload (mechanism 1 above). With the
  ring-aging bug fixed, remaining rejections are legitimate — and in
  `folded` mode every one of them surfaces to its writer as a retryable
  `40001` instead of silent loss.
- `blobsql wal-list <db>` shows pending entries; a growing pending tail
  with no applier running means folds are not happening (check
  `--wal-apply-interval`, or run `blobsql apply` from cron/a function).

## Choosing a level

- **Default (`on` / `strong`)**: read-your-writes across connections; the
  right choice for almost everything. In WAL mode it still carries the
  mechanism-1 residual — acceptable for single-writer deployments, which
  never trigger it.
- **`off` / `local` (`eventual`)**: lowest latency; use when the write is
  idempotent or the client can reconcile, and (in WAL mode) when the
  mechanism-1 residual is acceptable for the workload.
- **`remote_apply` (`folded`)**: writes that must not be silently lost
  under multi-writer concurrency — the ack means permanent. Costs one fold
  pass of latency per commit; do not mix with async writers on the same
  database.
