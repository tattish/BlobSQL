# Windowed WAL audit after folding — design

Status: design only, not implemented. Backlog item in
[implementation-plan.md](implementation-plan.md). Companion to
[wal-sync-mode.md](wal-sync-mode.md) (full sync prevents the residual
window; this audit detects, alerts, and repairs after the fact).

## What already exists (verified in `engine.py`, do not rebuild)

- **Stranded-entry repair.** `apply_wal` folds every listed entry whose
  pair is in neither the applied nor the skipped ring — including
  entries with `seq <= wal_seq` (stranded by a racing applier). A dropped
  record whose blob is still live is therefore already detected and
  re-folded (guard-checked) on the next apply run.
- **Eager GC.** After the manifest CAS commit, `apply_wal` deletes the
  entry blobs of the whole batch — applied *and* tombstoned — best
  effort; `cleanup()` reclaims survivors (e.g. crash between commit and
  GC).
- **Locking.** `apply_wal` holds the container lock and takes a lease on
  all domains for its whole run. An in-process post-fold audit needs no
  new locking.
- **Bounded rings.** `wal_applied` / `wal_skipped` remember the newest
  1024 `(seq, writer)` pairs each; `wal_seq` is the high-water mark.

## Goal

A verification pass that runs **after folding**, over the **window** the
rings still remember, plus alerting and an optional versioned extension.
It formalizes the existing repair as checked invariants and adds the one
detection class blob versions uniquely enable (dropped-and-deleted).

## Window definition

- Remembered seqs: pairs in `wal_applied` ∪ `wal_skipped` (newest 1024
  each), plus the pending tail (`seq > wal_seq`).
- Older dispositions are unknown from the current manifest; recovering
  them needs manifest version history (the non-windowed variant — out of
  scope here).

## Checks

| Id | Check | Detects | Action |
|---|---|---|---|
| A1 | Live entry, `seq <= wal_seq`, in window, pair in neither ring | Unaccounted processed entry (bug detector; stranded repair should have caught it) | Re-fold via the guarded path (stranded repair) |
| A2 | Live entry whose pair is in applied ∪ skipped | GC survivor (crash between commit and GC) | Delete blob (cleanup, idempotent) |
| A3 | New pairs in `wal_skipped` during this fold | Guard rejections — the "we hit the problem" signal | Alert/report; see limits below |
| V1 | Delete-marked entry, pair in applied (versioning only) | Retract-after-fold: writer saw failure but the write was durable; client may retry → duplicate risk | Report |
| V2 | Delete-marked entry, pair in neither ring, `seq <= wal_seq`, in window (versioning only) | Dropped **and** deleted — invisible to `list()` | Recover from the retained version (`get(version_id=...)`), re-fold via the guarded path; if no version retained, report permanent loss |

A-checks run on any backend. V-checks require `list_versions()` +
retained versions, i.e. store versioning enabled.

## Where it runs

- **Post-fold hook in `apply_wal`** — same lease, same container lock,
  same process; no new lock protocol. Runs A1–A3 after the commit; V1–V2
  when versioning is active.
- **Standalone `blobsql audit`** — takes the same lease `apply_wal`
  takes; repair actions reuse the guarded fold path (i.e. run
  `apply_wal`), so they inherit its race safety. WAL writers ignore the
  applier lease — the same exposure `apply_wal` itself has today; the
  guarded fold path, not the lease, is the cooperation mechanism.

## Versioning prerequisite

`enable_versioning()` exists on every backend but is never called
today; fs:// emulates versioning always-on. S3/Azure/GCS need versioning
enabled (operator action or at container-create time) for V1/V2 — and
note that eager GC of entry blobs then leaves delete markers with
retained old versions, which is exactly what V2 recovers from.

## Cleanup policy decision (open)

Tombstoned entry blobs are currently eager-GC'd with the rest of the
batch, which destroys the forensic evidence A3/V2 would inspect.
Proposal: retain tombstoned blobs (skip them in eager GC) and reclaim
them via `cleanup()` after a grace period. Behavior change — needs a
decision before implementation.

## Honest limits

- **The N3 residual is invisible to store-state audit.** A writer that
  returned success and whose entry is tombstoned later is properly
  accounted for in the rings — the store looks consistent. A3 alerts on
  tombstone *rate* but cannot prove silent loss; only writer-side
  receipts (full sync, [wal-sync-mode.md](wal-sync-mode.md)) close that
  case.
- Window bound (1024): older entries' dispositions are unauditable from
  the current manifest alone.
- Detection is after the fact; nothing here prevents the race.

## Testing plan

- Unit: A1/A2/A3 with crafted manifests and entries (helpers already in
  `tests/test_wal.py`); V1/V2 on fs:// (always versioned).
- Fault injection: crash between commit and GC → A2 catches the
  survivor; retract-after-fold → V1 reports.
- Stability loops as with N2/N3 (20–40 consecutive concurrent runs).
