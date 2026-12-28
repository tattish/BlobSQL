# Filesystem backend (`fs://`) concurrency vs. real object stores

`FileSystemBackend` (`src/blobsql/backends.py`) emulates the multiversion
S3/Azure/GCS object-store semantics on a local directory. It backs `fs://`
store URIs and most of the test suite. **Its concurrency semantics are not
identical to real object stores**, and the differences matter when
interpreting test results — in particular, a concurrency failure on `fs://`
is not automatically an engine bug.

## What matches real object stores

- **Conditional writes** (`if_match` / `if_none_match`): the emulator takes
  a per-key threading lock plus a cross-process `flock(2)` lock, then checks
  and writes — equivalent to server-side If-Match / If-None-Match. WAL
  sequence allocation via create-if-absent is sound because of this.
- **Data file writes** go through temp-file + `os.replace` (atomic rename).

## Where the emulator differs

### 1. "Current version" metadata tore under concurrency (FIXED)

Real object stores track the current version as server-side atomic
metadata: a GET always returns one complete, consistent version. The
emulator stores it as a pointer file, `.versions/<key>/current`, which was:

- **written non-atomically** (truncating `open("w")` + `write`) in `put()`
  and `delete()`, and
- **read with no lock** in `get()`, `head()`, `_read_current()` and
  `list()`.

A concurrent reader could catch the file mid-write and observe a partial or
empty version id, producing:

- spurious `NotFound` on objects that exist and were never deleted,
- stale version reads (a complete but older id),
- `list()` rows whose etag (read from the plain-path data copy) and
  version_id (read from the pointer) come from *different* versions.

Measured with a stress test (8 s, 4 writer threads + 8 reader threads
hammering `put()`/`get()`/`head()`/`list()` on one never-deleted key):
**450 spurious `NotFound` reads and 197 `list()` rows with torn/empty
version ids.**

**Fix (landed):** `put()` and `delete()` now write the pointer via
`_write_current()` — temp file + `fsync` + `os.replace` — so lock-free
readers always see a complete old-or-new pointer, matching S3 semantics.
The stress test above now produces zero torn reads. This was the confirmed
root cause of the intermittently failing multi-writer WAL tests; together
with the WAL staleness-check fixes (see
[implementation-plan.md](implementation-plan.md)) those tests are stable
over 40 consecutive runs and the `multiwriter_flaky` quarantine is lifted.

### 2. Version ids are per-instance counters

`_next_version_id()` is an in-memory counter (`v1`, `v2`, ...) per
`FileSystemBackend` instance. Two instances opened on the same root
directory mint overlapping version ids, so same-key writes from both can
overwrite each other's version file. Real stores assign version ids
server-side, unique per object.

### 3. `list()` is a directory walk, not a consistent snapshot

Real stores return strongly consistent listings. The emulator walks the
directory and reads each file unlocked; a listing concurrent with writes
can mix states. (Files deleted mid-walk are skipped via `FileNotFoundError`,
but the etag/version_id pairing can still mismatch — see 1.)

## Consequences

- **The pointer-tear class of failures is fixed** (see 1 above). The
  remaining differences (2. per-instance version-id counters, 3. unlocked
  directory-walk listings) are lower-risk: version-id collisions need two
  `FileSystemBackend` instances on one root, and `list()` tearing now only
  affects the etag/version_id pairing of individual rows, not object
  existence.
- **Do not read a concurrency failure on `fs://` as an engine bug** without
  first ruling out emulator differences (run a stress reproduction; any
  `NotFound` on a never-deleted key indicates a backend problem).
- Single-threaded use is unaffected. Cross-process *writer* coordination is
  sound (flock); the original tearing window was concurrent *readers* vs.
  writers, within one process or across processes.

## Fix status

1. **Done:** the `current` pointer is written atomically (temp file +
   `os.replace`) in `put()` and `delete()` — lock-free readers always see a
   complete old-or-new pointer, matching S3 semantics.
2. **Open (optional):** make `list()` derive data and version_id from the
   same version (read the pointer, then the versioned data file); review
   the per-instance version-id counter (two instances on one root can mint
   overlapping ids).
3. **Done:** the previously quarantined multi-writer WAL tests
   (`test_concurrent_wal_writers_no_lost_updates`,
   `test_concurrent_wal_writers_reader_sees_all_before_apply`) passed 40
   consecutive runs after the pointer fix plus the WAL staleness-check
   fixes; the `multiwriter_flaky` marker and the CI deselection are
   removed.
