# Bulk load — design

Status: **partially implemented**. Part 2's Delta path is implemented
(`DeltaImporter` / `blobsql import-delta`, one table at a time, with
Snappy decoding via our own `snappy.py`); Part 1 (streaming COPY,
PRAGMA relaxation, parallel upload) and the Iceberg path remain design.
The DuckDB-over-pgwire loader path is implemented and measured (see
"DuckDB as a bulk loader" below). Baseline measurements were taken on
the pre-import code (fs:// backend, pgwire COPY, ~90-byte 4-column
rows); the fast paths below are proposals with a benchmark plan, not
measured results yet.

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
   rises with batch size. A second fixed cost scales with **block
   count**, not rows — measured in "Block size drives per-load overhead"
   below.
2. **Index maintenance is cheap** for a simple B-tree append (70k vs 72k
   rows/s); drop-index/load/recreate remains available as plain SQL for
   heavier indexes.
3. **WAL mode** takes no lease (nothing is fenced) and acks at entry
   append; measured somewhat slower than Phase 1 for single big COPYs on
   local disk, but avoids lease waits and manifest-CAS serialization on
   real stores.

## DuckDB as a bulk loader (measured)

DuckDB's postgres extension can `ATTACH` a blobsql database and load a
Parquet file (or any DuckDB-readable source, including Delta via its
delta extension) straight into a table:

```sql
ATTACH 'dbname=testdb host=127.0.0.1 port=5432 user=test' AS bq (TYPE postgres);
INSERT INTO bq.loadtest SELECT * FROM read_parquet('src.parquet');
```

How it works on the wire (verified by packet capture): DuckDB wraps the
INSERT in `BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ`, then sends
`COPY "public"."loadtest" ("id", ...) FROM STDIN (FORMAT BINARY)` —
quoted, schema-qualified identifiers and the PostgreSQL **binary** COPY
format — then COMMIT. One INSERT = one blobsql write session = one
atomic manifest commit, with the lease held (fenced) for the whole load.

Server support this required (now implemented):

- COPY parsing accepts quoted and `"public"`-qualified identifiers
  (DuckDB always sends `"public"."table"`).
- `COPY ... FROM STDIN (FORMAT BINARY)`: CopyInResponse advertises
  binary, and the binary row stream decodes per the catalog's
  declared-type OIDs, gated to the OIDs whose binary form is
  well-defined (bool, bytea, int2/4/8, float4/8, text/varchar, uuid);
  date/timestamp/numeric columns are refused loudly (0A000) rather than
  silently misdecoded.

Measured (fs:// backend, 4 MiB blocks, 100k rows, id BIGINT /
name VARCHAR / score DOUBLE, source Parquet written by DuckDB itself;
the block-size effect is quantified in the next section):

| Scenario | Throughput |
|---|---|
| DuckDB autocommit `INSERT INTO bq.t SELECT * FROM read_parquet(...)` | 121k rows/s |
| DuckDB explicit BEGIN/COMMIT around the same INSERT | 117k rows/s |
| Direct wire COPY of the same rows (text, baseline) | 120k rows/s |

DuckDB-over-pgwire runs at parity with the raw wire COPY ceiling — at
a sane block size the protocol is not the bottleneck (see the next
section for what is). Note DuckDB wraps even a plain INSERT in its own
BEGIN/COMMIT, so both DuckDB rows above are one write session each;
their difference is noise.

Caveats: type fidelity is gated on the wire-safe OID set (date/timestamp
fall back to value inference on results); binary COPY input for those
types is refused until their codecs land. DuckDB reads results back via
`COPY ... TO STDOUT (FORMAT BINARY)`, which is supported.

## Block size drives per-load overhead (measured)

Controlled experiment: the same 100k-row load (~2.7 MB of database,
id BIGINT / name VARCHAR / score DOUBLE) committed once, at two block
sizes, measured both directly through the engine (`WriteSession`) and
through the pgwire/DuckDB path above. Block size is fixed at container
creation (`Container.create(blocksize=...)`, default 4 MiB,
`manifest.DEFAULT_BLOCKSIZE`).

| Block size | Blocks in manifest | Engine direct | Wire / DuckDB |
|---|---|---|---|
| 4 KiB | 656 | 13.5k rows/s | ~12k rows/s |
| 4 MiB (default) | 1 | 574k rows/s | ~120k rows/s |

Findings:

1. **Per-load overhead scales with block count, not row count.** The
   data volume is identical (~2.7 MB); only the block count changes
   (656 vs 1), and throughput moves ~40x on the direct path and ~10x on
   the wire path. Every commit uploads each changed block with a
   sequential head+put (`_upload_blocks_to`) and the manifest lists
   every block, so each block pays a fixed cost per commit.
2. **On real object stores the amplification is worse**: each block
   costs 2 RTTs serially today (Part 1.3 proposes parallel upload), so
   a 656-block commit is ~1300 serial RTTs before any data flows.
3. **The default 4 MiB block size is the right choice for bulk load.**
   Small blocks punish a load ~10x through the wire and ~40x directly;
   large blocks amortize the per-commit fixed cost over the whole load.
4. **At 4 MiB the wire path becomes the bottleneck** (~120k rows/s vs
   the engine's ~574k rows/s on the same data): pgwire framing, COPY
   parsing and per-row Python binding cost more than the store work.
   The native `import-delta` path (Part 2) bypasses this entirely.

Caveat: the baseline table at the top was measured on older code with
different row shapes (~90-byte 4-column rows), so its absolute numbers
are not directly comparable; the block-size comparison here is
same-code, same-data, controlled.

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

### 2.2 Delta load path — IMPLEMENTED (v1)

`DeltaImporter` (`blobsql import-delta <db> <table> --prefix <dir>
[--source <uri>] [--append]`) implements the path above with one
design refinement discovered during implementation: blobsql exporter
logs accumulate **full-snapshot generations append-only** (each tick's
part file is the whole table at that version, and all generations stay
active), so the importer loads the **newest log version's adds only**
for exporter logs, while standard Spark logs use the standard
active-set semantics (adds minus removes across all versions). Both
are detected from the log (exporter logs carry `exportVersion` in
metaData). Multi-table exporter output is refused with a clear error;
`--tables <one>` exports and standard single-table Spark directories
are the supported inputs. Verified by 7 tests x 4 backends in
`tests/test_delta.py`, including a real pyarrow Snappy fixture in a
hand-built standard Spark layout, and a CLI smoke test
(create -> write -> export-delta -> import-delta -> query).

Remaining from the original design: streaming Parquet decode (whole
file in memory per part file today), watermark/incremental loads, and
the Iceberg path.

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

1. **Format order**: Delta done (v1 implemented); Iceberg next (needs
   the Avro decoder) — confirm priority.
2. **Snappy**: resolved — own decoder implemented and wired into the
   Parquet reader (see 2.2).
3. **Exposure**: resolved for Delta — CLI job (`import-delta`); a
   wire-level statement remains open if wanted.
4. **Watermark storage**: meta table in the target db vs manifest
   extension (for the incremental follow-up).
5. **Incremental default**: full reload default with opt-in
   incremental (recommended) or the reverse?
