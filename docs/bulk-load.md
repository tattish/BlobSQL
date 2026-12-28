# Bulk load — design

Status: **design only**, not implemented. Baseline measurements were taken
on the current code (fs:// backend, pgwire COPY, ~90-byte 4-column rows);
the fast paths below are proposals with a benchmark plan, not measured
results yet.

## Goals

- Bulk load a table from **arbitrarily large input**, in one atomic
  commit, with **fencing** available: the load may block other writers on
  the database for its whole duration (readers are never blocked — they
  read the last committed manifest and see the load atomically at
  commit).
- Performant without operational hassle: no restarts, no special
  deployment; a load is an ephemeral job like any other blobsql writer.
- **The input is typically an Iceberg or Delta table** on object storage
  (often the same store). The design therefore includes a native
  table-format load path that bypasses SQL row-by-row ingestion.

## Measured baseline (current code)

Through the pgwire frontend, `fs://` backend (local disk — engine-bound
numbers, no network RTT):

| Scenario | Throughput |
|---|---|
| One COPY, 10k rows | 45k rows/s |
| One COPY, 100k rows | 72k rows/s |
| One COPY, 500k rows | 82k rows/s (~7 MB/s) |
| 100 × 1k-row COPYs (same 100k total) | 5k rows/s — **14× slower** |
| One COPY, 100k, with a B-tree index | 70k rows/s |
| WAL mode, one COPY 100k / 500k | 55k / 63k rows/s |

Findings:

1. **Batch shape dominates.** Every autocommit statement pays a fixed
   per-session cost (lease, snapshot, block diff, upload, manifest CAS).
   One large COPY amortizes it; many small ones drown in it. Throughput
   rises with batch size.
2. **Index maintenance is cheap** for a simple B-tree append (70k vs 72k
   rows/s); drop-index/load/recreate remains available as plain SQL for
   heavier indexes.
3. **WAL mode** takes no lease (nothing is fenced) and acks at entry
   append; measured somewhat slower than Phase 1 for single big COPYs on
   local disk, but avoids lease waits and manifest-CAS serialization on
   real stores.

## Part 1 — wire-path fast fixes (COPY streaming + engine overhead)

### 1.1 Streaming COPY FROM STDIN

Today `_read_copy_data` buffers the **entire** COPY payload in server
memory until CopyDone, then inserts. For arbitrarily large batches this
is the hard blocker. Design: parse CopyData messages incrementally,
decode rows in chunks (e.g. 10k–50k), `executemany` each chunk into the
**same single write session**, commit once at CopyDone.

- Memory bounded by chunk size, independent of load size.
- Atomicity unchanged: one session, one manifest CAS; an error or
  disconnect mid-stream aborts the session — nothing is committed.
- Fencing unchanged: the lease is held for the whole load.
- Applies to simple and extended protocol COPY alike.

### 1.2 Working-copy PRAGMA relaxation

`WriteSession.connect()` currently sets `PRAGMA journal_mode=WAL` and
`PRAGMA synchronous=FULL` on the **ephemeral local working copy** —
fsync and journal overhead on a disposable file. Durability in blobsql
comes from block upload + manifest CAS, not from the local file, so for
write sessions this is pure overhead. Proposal: `synchronous=OFF` (and
journal off/memory) on write-session connections.

Safety argument: a crash mid-session corrupts at worst the local working
copy, which is discarded — no manifest CAS happened, nothing committed,
the store is untouched. `_image_bytes` (checkpoint + read) must be
adjusted for the non-WAL journal mode (checkpoint becomes a no-op; the
db file is read directly after each committed local transaction).

### 1.3 Parallel block upload

`_upload_blocks_to` uploads **sequentially** (head + put per block). On
real object stores each block costs 2 RTTs serially; a 500k-row load is
~45 MB ≈ a dozen 4 MiB blocks (plus index pages), so serial RTTs dominate
wall time there. Proposal: `ThreadPoolExecutor` (stdlib) with a bounded
worker count (e.g. 8–16) in `_upload_blocks_to`.

Safety: blocks are content-addressed and immutable — concurrent PUTs of
the same key carry identical bytes, order is irrelevant, and the manifest
CAS is unchanged. The block cache fill stays after each successful put.

Expected impact: largest on real stores (RTT-bound loads), modest on
fs://. To be measured (see benchmark plan).

## Part 2 — native Delta/Iceberg bulk load (the special path)

Rationale: the input is a **columnar table format on object storage**,
not a row stream. Going through SQL COPY pays protocol + SQL parse +
per-row Python overhead for data that is already stored as files. A
serverless load job reads the table's data files directly and commits
once — the natural shape for blobsql's ephemeral-writer model.

### 2.1 What the repo already provides (verified in code)

- `delta.py`: `read_delta_table(store, prefix)` and
  `DeltaExporter._read_log` / `_active_files` — Delta log reading,
  snapshot resolution, active-file computation. The repo *writes* this
  format via `export-delta`, so a round-trip test vehicle exists.
- `parquet.py`: `read_parquet(data)` — Parquet decoder (PLAIN encoding,
  OPTIONAL def levels, UNCOMPRESSED/GZIP, Data Page V1) written for
  Delta data files.
- The type-mapping tables (`_DECL_TYPES`, codecs) for target schema
  mapping.

### 2.2 Delta load path

```
blobsql load-delta --source <store-uri>#<prefix> --target <db>.<table>
    [--mode lease|wal] [--incremental]
```

1. Resolve the source snapshot from `_delta_log` (reuse
   `read_delta_table`): active `add` files, schema from `metaData`.
2. Map Delta schema → SQLite declared types (reverse of `_spark_type`;
   reuse `_DECL_TYPES` semantics; bool/uuid via the existing codecs).
3. Open ONE `WriteSession` on the target (lease mode: fence; wal mode:
   no fence, one entry), stream each Parquet data file: decode → convert
   rows → chunked insert (reuse Part 1.1's chunked insert).
4. Single commit at the end (manifest CAS, or one WAL entry).
5. `--incremental`: record the loaded Delta version as a watermark (see
   2.4) and load only files added since.

Limits to close or document: `read_parquet` loads a whole file into
memory (streaming decode per row-group is a follow-up); codecs are
UNCOMPRESSED/GZIP only — **Spark's default is Snappy**, so a pure-Python
Snappy decoder (~100 lines, raw block format) or an explicit
"unsupported codec" error is required before real-world Delta inputs
work. ZSTD is not in stdlib — document as unsupported.

**Snappy: resolved.** `src/blobsql/snappy.py` implements the raw-block
decoder (our own, MIT, decode-only, written from the public format
spec). Validated three ways against the reference implementation
(cramjam, dev environment only — the repo stays stdlib-only): reference-
compressed fixtures round-trip, and six hand-crafted vectors (copy-1/2/4,
overlapping copies, extended-length literals, high offset bits) agree
with cramjam and the expected outputs. Measured on the dev machine:
~54–73 MB/s copy-dense, ~73–100 MB/s literal-dense (cramjam: ~500 MB/s)
— adequate for the bulk-load design where decode overlaps network GETs.
22 tests in `tests/test_snappy.py`.

### 2.3 Iceberg load path

Iceberg data files are also Parquet, but metadata is JSON + **Avro**
manifest lists. The repo has no Avro reader — the main new component is
a stdlib-only Avro binary decoder for the manifest-list/manifest-file
subset (record schema resolution, primitives, arrays, unions;
~200–300 lines). Then: version-hint/metadata JSON → current snapshot →
manifest list → manifest files → data files, same loader core as Delta.
Partition pruning from manifest metadata is optional v1.

**Recommendation: Delta first** (all readers except Snappy exist
today), Iceberg after the Avro decoder lands.

### 2.4 Loader core (shared by both formats)

- **Schema mapping + conversion**: source types → SQLite declared types;
  strict column match (name + type) in v1 — mismatch errors with a diff
  listing; schema evolution handling is a later item.
- **Chunked insert** into one working copy (Part 1.1 machinery).
- **Sorted input is the best case**: if source files are sorted by the
  target's primary key, SQLite inserts are append-only → minimal page
  churn → minimal changed blocks → minimal upload. Unsorted input still
  works; block diff just covers more pages.
- **Parallelism, honestly bounded**: file GETs are network-bound and
  Parquet decode is pure-Python CPU-bound (GIL). Overlap decode of file
  N+1 with insert of file N via a producer thread + queue — this helps
  when network-bound; CPU-bound decode stays serial. Measure before
  adding process pools.
- **Atomicity**: one commit per load job — all files or nothing, same as
  COPY.

### 2.5 Watermark / incremental semantics

- Watermark = Delta log version (or Iceberg snapshot id) of the loaded
  source snapshot, stored in a meta table inside the target database
  (alternative: manifest extension — open question below).
- Retry safety: the watermark advances only in the same commit as the
  data; a crashed load leaves both unadvanced, so a re-run redoes the
  load cleanly. Content-addressed blocks make repeated uploads
  idempotent at the storage layer.
- Full reload remains the default; `--incremental` opts in.

## Fencing modes (both parts)

| Mode | Writers blocked | Readers | Ack point |
|---|---|---|---|
| Phase 1 lease (default for loads) | yes, for the whole load | never blocked; see load at commit | manifest CAS |
| WAL entry | no | see entry via tail folding immediately | entry append; fold async |

The user's scenario (fencing acceptable) maps to the lease mode; WAL
mode is there when loads must not block.

## Benchmark plan

1. **Part 1 before/after on fs://**: buffered vs streaming COPY at
   100k/500k/2M rows (memory profile included); PRAGMA on/off;
   upload workers 1 vs 8.
2. **Part 2 round-trip**: seed a db → `export-delta` → `load-delta`
   into a fresh db → verify row equality against ground truth; compare
   rows/s vs COPY of the same data. Same vehicle later for Iceberg once
   an Avro reader exists (generate test metadata with a small fixture
   writer or hand-built files).
3. **Real providers**: opt-in runs via the existing `real-providers`
   workflow for S3 numbers (RTT-bound behavior is only measurable
   there).
4. Stability loops as usual for anything touching the write path.

## Open questions (input needed)

1. **Format order**: Delta first (recommended — readers exist) vs
   Iceberg first (needs the Avro decoder).
2. **Snappy**: resolved — own decoder implemented (see 2.2).
3. **Exposure**: CLI/API job only (recommended — matches the serverless
   model), or also a wire-level statement later?
4. **Watermark storage**: meta table in the target db vs manifest
   extension.
5. **Incremental default**: full reload default with opt-in
   incremental (recommended) or the reverse?
