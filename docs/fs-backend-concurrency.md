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

### 1. "Current version" metadata tears under concurrency (confirmed)

Real object stores track the current version as server-side atomic
metadata: a GET always returns one complete, consistent version. The
emulator stores it as a pointer file, `.versions/<key>/current`, which is:

- **written non-atomically** (truncating `open("w")` + `write`) in `put()`
  and `delete()`, and
- **read with no lock** in `get()`, `head()`, `_read_current()` and
  `list()`.

A concurrent reader can catch the file mid-write and observe a partial or
empty version id, producing:

- spurious `NotFound` on objects that exist and were never deleted,
- stale version reads (a complete but older id),
- `list()` rows whose etag (read from the plain-path data copy) and
  version_id (read from the pointer) come from *different* versions.

Measured with a stress test (8 s, 4 writer threads + 8 reader threads
hammering `put()`/`get()`/`head()`/`list()` on one never-deleted key):
**450 spurious `NotFound` reads and 197 `list()` rows with torn/empty
version ids.** Minimal reproduction:

```python
import threading
from blobsql.backends import FileSystemBackend, NotFound

store = FileSystemBackend("/tmp/tear")
store.put("k", b"v0")                      # key exists, never deleted
stop = threading.Event()

def writer():
    i = 0
    while not stop.is_set():
        i += 1
        store.put("k", f"v{i}".encode())   # rewrites the pointer file

def reader():
    while not stop.is_set():
        try:
            store.get("k")
        except NotFound:
            print("torn read: NotFound on a live key")  # must never happen

ts = [threading.Thread(target=writer)] + \
     [threading.Thread(target=reader) for _ in range(8)]
[t.start() for t in ts]
threading.Event().wait(8)                  # run for 8 seconds
stop.set()
[t.join() for t in ts]
```

On real S3/Azure/GCS this loop cannot produce a `NotFound`: the metadata
read is atomic server-side.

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

- **Multi-threaded tests on `fs://` can fail intermittently in ways that
  would not occur on real object stores.** Known case: the multi-writer
  WAL tests (`test_concurrent_wal_writers_no_lost_updates`,
  `test_concurrent_wal_writers_reader_sees_all_before_apply`) fail ~30% of
  runs with rows missing although every writer thread reported success —
  the WAL read paths (`wal_pending`, reader WAL-tail, `apply_wal`) read
  through exactly the unlocked pointer reads above. These tests are marked
  `multiwriter_flaky` and deselected in CI until the emulator is fixed.
- **Do not read a concurrency failure on `fs://` as an engine bug** without
  first ruling out emulator tearing (run the reproduction above; any
  `NotFound` on a never-deleted key indicates tearing).
- Single-threaded use is unaffected. Cross-process *writer* coordination is
  sound (flock); the tearing window is concurrent *readers* vs. writers,
  within one process or across processes.

## Planned fix (backlog)

1. Write the `current` pointer atomically (temp file + `os.replace`) in
   `put()` and `delete()` — lock-free readers then always see a complete
   old-or-new pointer, matching S3 semantics.
2. Optionally make `list()` derive data and version_id from the same
   version (read the pointer, then the versioned data file).
3. Re-run the stress test above and the quarantined WAL tests (~20 runs);
   if stable, lift the `multiwriter_flaky` quarantine in
   `.github/workflows/tests.yml`.
