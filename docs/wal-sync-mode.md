# Synchronous (full-sync) mode for WAL — design and implementation

Status: **implemented** (wait-for-fold variant, see below). Serve flag:
`--wal-sync`; session level: `WriteSession(consistency="folded")`.

## Verdict on the original confirm-CAS design (analyzed, rejected)

The first version of this doc proposed a `wal_confirmed` manifest ring:
the writer would CAS its pair into the ring after append and return
success at that confirmation, with the applier folding only confirmed
entries. **Analysis showed this does not close the silent-loss window:**

- Confirmation happens *before* the fold, and a confirmed entry is still
  *pending*. The applier's consistency guard re-validates at **fold**
  time, later. Between confirmation and fold the base can still change
  (another writer retracts a base pair; the bounded rings age out
  mid-drain — reproduced in `repro_ring_aging.py`), so the guard can
  still tombstone a confirmed entry **after** the writer returned
  success. Silent loss persists.
- If the applier skipped the guard for confirmed entries instead, the
  result is worse: a stale-based fold clobbers concurrent writes.

The root issue: for delta entries, validity depends on the state at
*fold* time, which no writer-side pre-fold acknowledgment can freeze.
The only sound success point is the fold itself.

## Implemented design: wait-for-fold (success after fold)

Success is returned only when the writer's own `(seq, writer)` pair
appears in the manifest's **applied ring** — i.e. after its entry has
been folded by the guard-checked applier path. A folded entry can never
be tombstoned (tombstones only apply to pending entries; the fold lives
in the append-only chain), so **success ⇒ folded ⇒ permanent**. Both
reproduced loss paths close:

- Multi-writer base retraction → the waiter sees its pair in
  `wal_skipped` → retryable `WalSnapshotStale`, never silent success.
- Ring-aging false tombstone → same: visible error, client retries.

No manifest changes are needed (no `wal_confirmed` ring, no orphan
repair — the existing guard plus at-least-once client retry already
cover the crash windows).

### Writer protocol (consistency="folded")

1. Snapshot + append + post-PUT checks — unchanged.
2. **Self-apply**: run one `apply_wal` tick immediately, folding our own
   entry in the common case instead of waiting for the next background
   tick. Lease contention just means another applier is running.
3. **Poll** the manifest (50 ms), classifying our pair:
   - in `wal_applied` → success (guard-approved fold, permanent);
   - in `wal_skipped` → retract blob, raise `WalSnapshotStale`;
   - `seq <= wal_seq` with the pair in neither ring (aged out of both
     bounded rings, or stranded) → one repair pass (`apply_wal` folds
     stranded entries guard-checked), re-classify; still ambiguous →
     `WriteConflict` (never guess);
   - still pending at the deadline (`wal_fold_timeout`, default 30 s) →
     retract (safe: `seq > wal_seq` means definitely unprocessed) and
     raise `WriteConflict`.
4. Every ~10th poll retries the self-apply, so a waiter that lost the
   first lease race still gets folded promptly.

### Cost and limits

- Latency: one fold pass per commit (self-apply) — concurrent waiters
  share apply runs (group commit). This is the deliberate price of
  closing the window; async mode (`consistency="eventual"/"strong"`)
  remains the low-latency default.
- Do not mix sync and async WAL writers on the same database (async
  writers can still build tails that age rings out from under sync
  waiters; their tombstones surface as visible errors to waiters, but
  the async writers themselves keep the silent-loss risk).
- Readers are unchanged: they fold the pending tail, so a reader can
  see an entry whose writer has not been acked yet (status quo).
- Timeout after ack-less wait: a late fold after the timeout is the
  usual at-least-once duplicate risk, as with any crash window.

### Verification

- `tests/test_wal.py`: folded requires WAL; commit success lands in the
  applied ring with no separate apply; waiter sees guard tombstone as
  `WalSnapshotStale`; timeout without applier retracts and fails;
  8 concurrent folded writers with ground truth (20/20 stability runs).
- `tests/test_serve_wal.py`: `--wal-sync` wiring; wire autocommit write
  is folded (nothing pending) at ack time.
- `repro_sync_check.py` (WSL `~/blobsql-ci`): replays the ring-aging
  repro scenario and checks every tombstoned entry produces a visible
  error for its sync-mode waiter.
- Full suite: 354 passed.

## Related items (status)

- **Ring-aging guard bug: FIXED** (chain-anchored base validation —
  folds record (wal_seq, wal_writer) provenance on chain entries; the
  guard's membership check uses ring + chain + pass evidence). The
  original repro now folds all entries with zero tombstones. Full-sync
  mode remains valuable for the multi-writer residual (legitimate guard
  rejections surface as errors either way, but async acked writers of
  legitimately-rejected entries still lose silently — wait-for-fold
  closes that ack gap).
- **Deep-chain recursion limit: FIXED** (`resolve_blocks` is iterative).
- fs:// `list()` reads+md5-hashes every file per call (O(n²) WAL append
  scans on the emulator) — open, see implementation-plan.md backlog.
