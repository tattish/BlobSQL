# Synchronous confirmation mode for WAL (full sync) — design

Status: design only, not implemented. Backlog item in
[implementation-plan.md](implementation-plan.md). Context: the async WAL
protocol (Phase N2) plus the consistency-based folding guard (Phase N3)
leave one documented residual window — a writer whose pair-check passes
can still be tombstoned later by a cross-process applier in a rare
triple-coincidence case. An asynchronous append-and-check protocol
cannot fully close that window; something must linearize.

## Goal

Linearizable WAL writes with multiple writers: once a writer returns
success, its entry is final and every reader and applier observes it; no
silent-loss window. Keep most of WAL's benefit — the extra cost is one
small conditional write per commit, batchable.

## Core idea

The manifest CAS becomes the linearization point. With a strongly
consistent store, a single conditional write on one object is already a
linearization point — no quorum of machines is needed, only one
synchronous coordination step:

1. Writer appends the WAL entry (create-if-absent PUT) — unchanged.
2. Writer **confirms**: CAS the manifest, adding the entry's
   `(seq, writer)` pair to a new bounded ring `wal_confirmed`.
3. Writer returns success only after confirmation.

The applier folds **only confirmed** entries. Readers fold **only
confirmed** entries in sync mode. Because the writer returns success only
after the confirmation CAS, no client ever observes success for an
unconfirmed entry — and unconfirmed entries may still be retracted, so
they must stay invisible to readers.

## Manifest changes

- New bounded ring `wal_confirmed`: list of `[seq, writer]` pairs, cap
  1024, same compose/parse pattern as `wal_applied` / `wal_skipped`
  (old manifests parse via default).
- `wal_seq` semantics unchanged.

## Writer protocol (sync mode)

1. Snapshot (tip + pending tail from one consistent manifest fetch) —
   unchanged.
2. Build delta, append entry via create-if-absent PUT — unchanged.
3. Confirm: fetch manifest, add own pair to `wal_confirmed`, CAS
   (If-Match etag). On CAS failure, retry with a fresh manifest, bounded
   (`--wal-confirm-retries`). Confirmation is idempotent — re-adding the
   same pair is a no-op.
4. Post-confirm classification (mirrors the N3 ring classification):
   own pair in `wal_applied` → success (applier already folded); own
   pair in `wal_skipped` → defensive error (should not happen in sync
   mode, since the applier only folds confirmed entries).
5. On confirmation-retry exhaustion: retract (delete the entry) **only
   if** the pair is not in `wal_confirmed` — another process may have
   group-confirmed it in the meantime; if it is confirmed, treat as
   success. Otherwise delete and return a retryable snapshot-stale
   error. Safe because unconfirmed entries are never folded.

## Applier protocol (sync mode)

- Pending set computation unchanged (excludes `wal_applied` and
  `wal_skipped` pairs), but fold only entries whose pair is in
  `wal_confirmed`; leave unconfirmed entries pending.
- **Orphan repair** (closes the crash window): entries pending and
  unconfirmed beyond an aging threshold are repaired — HEAD the entry
  blob; if it exists, confirm it (CAS) and fold; if it is missing
  (retracted), tombstone into `wal_skipped`. Repair runs in
  `blobsql apply` and optionally in the background applier.

## Readers (sync mode)

Fold only confirmed entries in the WAL tail. Unconfirmed entries are
invisible until confirmed. Read-your-writes and linearizability hold
because writers return success only post-confirmation.

## Group confirmation (batching — optional optimization)

Confirmation only asserts "this entry blob is final". Any process can
verify that via HEAD (blob exists) and confirm on behalf of a crashed or
slow writer, so one manifest CAS can confirm many pairs (group commit).
Open policy questions: who group-confirms (applier during repair;
writers opportunistically) and the safety rules (never confirm an entry
whose blob is missing; never confirm a tombstoned pair).

## Mode rules

- Sync and async WAL writers must not mix on the same database — same
  class of limit as the existing Phase-1/WAL mixing rule. Serve flag:
  `--wal-sync`. Whether the mode is also recorded per-database in the
  manifest is an open question.
- The N3 guard (`base_cutoff` / `base_pending` + `wal_skipped`) stays as
  defense-in-depth and for async mode; in sync mode it is mostly
  redundant because only confirmed entries fold.

## Guarantees and cost

- Linearization point = the confirmation CAS. Once a writer returns
  success, the entry is confirmed and every reader/applier sees it. The
  N3 residual window is closed.
- Cost: one extra conditional manifest write per commit (or per group
  with batching) — a deliberate partial give-back of the latency Phase 2
  was designed to avoid.

## Failure matrix

| Failure | Behavior |
|---|---|
| Writer crashes after PUT, before confirm | Entry pending-unconfirmed, invisible to readers; orphan repair confirms it (blob exists) or tombstones it (blob missing). Client retries; duplicate risk same as current at-least-once semantics. |
| Writer crashes after confirm | Entry confirmed; applier folds it; client retry handled by seq / create-if-absent idempotency as today. |
| Applier crashes mid-fold | Manifest CAS atomicity unchanged. |
| Confirmation CAS contention | Bounded retries, then retract-and-retry; safe because unconfirmed entries are never folded. |

## Open questions

- Group-confirm policy: who may confirm on behalf of another writer, and
  when.
- Orphan aging threshold: seq distance vs wall-clock time (the manifest
  has no clock source today).
- Mode recording: serve flag only, or per-database state in the manifest.
- Interaction with `blobsql compact` (confirmed-ring entries should age
  out the same way as applied-ring entries).

## Testing plan

- Unit: confirm-CAS retry, retract after confirm-exhaustion, applier
  folds only confirmed, reader visibility boundary, orphan repair in
  both directions (blob exists / blob missing).
- Concurrency: multi-writer sync mode with no lost updates;
  fault-injection windows (crash between PUT and confirm, crash after
  confirm); group-confirm races.
- Stability loops as with N2/N3 (20–40 consecutive runs of the
  concurrent tests).
