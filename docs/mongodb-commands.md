# MongoDB frontend — command and operator reference

What the blobsql MongoDB wire frontend (`serve/mongowire.py`,
`serve/mql.py`, `serve/aggregate.py`) supports today, what it refuses,
and how it refuses it. This is the user-facing contract; the design
history lives in [mongodb-wire.md](mongodb-wire.md).

Status legend:

- **Supported** — implemented and tested (raw-socket wire tests plus
  dev-only pymongo 4.20.3 integration runs).
- **Partial** — works with documented caveats (read the note).
- **Refused** — the server answers a clean error instead of wrong
  results; the error code is named per item.

## Connection and namespace model

- Wire versions **8..13** advertised (MongoDB 4.2–5.0 era); current
  pymongo 4.x connects. OP_MSG for everything, plus the legacy OP_QUERY
  initial handshake. No OP_COMPRESSED, no exhaust cursors, no sessions
  (`logicalSessionTimeoutMinutes` deliberately not advertised, so
  drivers never send `lsid`/retryable-write machinery).
- **Trust auth only.** A backend served with any other auth mode
  refuses every command with `Unauthorized` (13). SCRAM is planned,
  not implemented.
- **Shared namespace**: the `$db` field routes through the same
  `Backend.resolve` as pgwire; a collection is the SQLite table
  `(_id BLOB PRIMARY KEY, doc TEXT)` in that database, visible to
  pgwire and direct SQLite as a plain table. One store, three
  dialects.
- **Databases must exist** (created on the SQLite/CLI side). An
  unknown `$db` answers `NamespaceNotFound` (26); there is no implicit
  database creation. Collections are created implicitly on first
  insert/upsert, like MongoDB.
- Documents are stored as relaxed Extended JSON v2 text; `_id` is a
  dedicated column (ObjectId as 12 raw bytes, other types as extJSON
  text).

## Commands

### Supported

| Command | Notes |
|---|---|
| `hello` / `isMaster` | Standalone hello; no setName/hosts/msg/compression fields |
| `buildInfo` | Reports version `7.0.0-blobsql` |
| `ping` | |
| `endSessions` | No-op ok (sessions are never opened) |
| `insert` | Documents via OP_MSG document sequence or inline array; generated `_id` ObjectIds; duplicate `_id` → 11000 |
| `find` | filter/sort/skip/limit/projection/batchSize/singleBatch; `collation` refused unless simple |
| `update` | Multi-update, upsert, replacement and operator updates; see operator tables below |
| `delete` | Single (`limit: 1`) and multi |
| `getMore` / `killCursors` | Driver-side batching works for find and aggregate cursors |
| `listDatabases` | Lists blobsql databases in the container |
| `listCollections` | Tables of the database (SQLite-internal `sqlite_%` hidden) |
| `create` | Explicit collection creation → `CREATE TABLE`; capped/time-series/clustered options refused (BadValue); existing name → `NamespaceExists` (48) |
| `aggregate` | Pipeline subset, see below; results batch through cursors |
| `count` | `query`/`skip`/`limit` honored; missing collection → `n: 0`. Note: pymongo's `count_documents` uses an aggregation pipeline (`$match`+`$group`), which is also supported; `estimated_document_count` uses this command |
| `distinct` | `key` + optional `query`; array fields contribute their elements; values extracted Python-side for exact BSON semantics |
| `createIndexes` | See [Indexes](#indexes) |
| `listIndexes` | See [Indexes](#indexes) |
| `dropIndexes` | See [Indexes](#indexes) |
| `findAndModify` | `query`/`sort`/`update`/`remove`/`new`/`upsert`/`fields`; returns the old document by default, the new one with `new: true`; `lastErrorObject` carries `n`/`updatedExisting`/`upserted`. One write session per command |
| `drop` | Drops the collection table; missing → `NamespaceNotFound` (26) |
| `dropDatabase` | Marks the whole blobsql database deleted through the engine API (blocks queued for cleanup) |

### Refused — CommandNotFound (59)

Everything not listed above answers `no such command: <name>` with
code 59, including:

- **Auth**: `saslStart`, `saslContinue`, `authenticate`, `logout`
  (trust mode only; SCRAM planned)
- **Sessions/transactions**: `startSession`, `commitTransaction`,
  `abortTransaction`, `killAllSessions`, `refreshSessions` (drivers
  never send these because no session timeout is advertised)
- **Replication/sharding**: `replSetGetStatus`, `replSetInitiate`,
  `isdbgrid`, `addShard`, `moveChunk`, ...
- **Administration**: `serverStatus`, `hostInfo`, `currentOp`,
  `killOp`, `getLog`, `setParameter`, `getParameter`, `fsync`,
  `shutdown`, `setFeatureCompatibilityVersion`, `listCommands`,
  `validate`, `compact`, `convertToCapped`, `renameCollection`,
  `cloneCollection`, `applyOps`, `profile`

## Query operators (find/update/delete filter, $match, count/distinct query)

**Supported:** equality (implicit, including null-matches-missing,
subdocument and array exact equality), `$eq`, `$ne`, `$gt`, `$gte`,
`$lt`, `$lte`, `$in`, `$exists`, `$regex` with `$options`
(`i`/`m`/`s`/`x`; `u` accepted as no-op; `l` refused), `$elemMatch`,
`$all`, `$size`, `$and`, `$or`, `$nor`, dot-notation paths including
numeric array indices (`"a.0"`), and the same operator set on `_id`
(against the dedicated `_id` column).

**Refused (BadValue, 2):** `$nin`, `$not`, `$mod`, `$text`, `$where`,
`$expr`, `$type`, `$bitsAllClear`/`$bitsAnySet`/..., `$geoWithin`/
`$geoIntersects`/`$near`/`$nearSphere`, `$comment`, `$rand`.

Caveats:

- **Type bracketing is best-effort.** MongoDB orders comparisons
  across BSON types; SQLite compares by storage class. Same-type
  filters (the common case) are exact; cross-type comparisons may
  differ.
- **Boolean vs int**: Python/SQLite treat `true == 1`; a filter
  `{a: 1}` can match `a: true`. Documented gap.
- Regexes run on Python `re`, not PCRE; exotic patterns may differ.
- `$all` with document or array elements is refused (scalar elements
  only).
- Filters run as SQL WHERE on the read path; `$elemMatch`/`$all`/
  `$size` and subdocument equality additionally have exact Python
  semantics in the matcher used by aggregation and update paths —
  rare divergences between the two paths are possible for deeply
  nested array cases.

## Update operators

**Supported:** `$set`, `$unset`, `$inc`, `$push` (with `$each`),
`$addToSet` (with `$each`), `$pull` (with condition documents),
replacement documents (a `_id` change is refused), upsert (base
document built from the query's equality fields, like MongoDB).
Dotted paths create intermediate documents.

**Refused (BadValue, 2):** `$rename`, `$min`, `$max`, `$currentDate`,
`$setOnInsert`, `$pop`, `$bit`, `$` positional and `$[]`/`$[ident]`
array filters, aggregation-pipeline updates.

Caveats:

- Updates are **fetch-transform-write** inside one write session
  (not SQL-side `json_set`), so operator semantics are exact but a
  large match set materializes documents in memory.
- `n` equals `nModified` in update responses (every matched document
  is rewritten; SQLite cannot distinguish matched from modified).

## Projection and sort

- **Projection**: inclusion, exclusion, dotted paths, `_id`
  suppression; mixing inclusion and exclusion (except `_id: 0`) is
  refused like MongoDB. `$slice`, `$elemMatch` and `$meta` projection
  operators are **not supported**.
- **Sort**: multi-key, directions `1`/`-1`, dotted paths via
  `json_extract`. Dotted `_id` sort paths (`"_id.x"`) are not
  implemented. Cross-type sort ordering is best-effort (type
  bracketing gap).

## Aggregation

**Stages supported:** `$match` (full query operator set, exact Python
semantics; leading `$match` stages also pushed down as a SQL
pre-filter), `$project` (inclusion/exclusion/dotted + computed fields
from field paths and literals), `$addFields`/`$set`, `$group`
(accumulators `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`,
`$push`, `$addToSet`; null and compound `_id` keys), `$sort`, `$skip`,
`$limit`, `$unwind`
(`preserveNullAndEmptyArrays`, `includeArrayIndex`), `$count`.

**Stages refused (BadValue, 2):** `$lookup` (deferred by decision),
`$facet`, `$graphLookup`, `$out`, `$merge`, `$bucket`, `$bucketAuto`,
`$sample`, `$replaceRoot`/`$replaceWith`, `$unionWith`, `$geoNear`,
`$indexStats`, `$collStats`, `$planCacheStats`, `$setWindowFields`,
`$densify`, `$fill`, `$search`, `$documents`, unknown stages.

**Expression operators are not implemented**: `$project`/`$addFields`/
`$group` accept field paths (`"$field"`) and literals only; `$add`,
`$concat`, `$cond`, `$ifNull`, arithmetic etc. are refused.

Caveats: stages run **in Python** over read-path documents (exact
semantics over SQL pushdown); `$sum`/`$avg` ignore non-numeric values;
`$push` skips null-valued fields; whole result sets materialize in
memory before batching out.

## Indexes

- `createIndexes` maps each key term to a SQLite **expression index**
  on `json_extract(doc, '<path>')` (ASC/DESC honored), in the same
  namespace — the index is visible to and usable by direct SQLite and
  pgwire queries on the table.
- `unique: true` maps to `CREATE UNIQUE INDEX` and is enforced
  (duplicate → 11000). Multiple NULLs (documents missing the field)
  do not collide, as in MongoDB.
- The `_id` key is served by the table's PRIMARY KEY; `_id`-only
  specs are a no-op success.
- Same-name re-create is a no-op (`IF NOT EXISTS`); a same-name
  index with a *different* key spec is **not** detected (documented
  gap — MongoDB would raise IndexKeySpecsConflict).
- Refused options (BadValue, 2): `sparse`, `expireAfterSeconds`
  (TTL), `partialFilterExpression`, `collation`, `wildcardProjection`,
  `hidden`, `storageEngine`.
- `listIndexes` returns the synthesized `_id_` spec plus every index
  whose definition parses back as one created through this frontend.
  **Indexes created by other means (direct SQLite, pgwire) on the
  same table are skipped** — documented gap.
- `dropIndexes` accepts a name or `"*"` (all but `_id_`); unknown
  name → `IndexNotFound` (27); dropping `_id_` → BadValue (2);
  missing collection → NamespaceNotFound (26).

## Error codes

| Code | Name | Raised for |
|---|---|---|
| 1 | InternalError | Unexpected failures (never drops the connection) |
| 2 | BadValue | Unsupported operators/stages/options, malformed commands, bad BSON |
| 13 | Unauthorized | Non-trust auth mode |
| 26 | NamespaceNotFound | Unknown `$db`; `drop`/`listIndexes`/`dropIndexes` on a missing collection; `dropDatabase` on a missing database |
| 27 | IndexNotFound | `dropIndexes` with an unknown index name |
| 43 | CursorNotFound | `getMore`/`killCursors` with an unknown cursor id |
| 48 | NamespaceExists | `create` on an existing collection |
| 59 | CommandNotFound | Any command not in the supported table |
| 11000 | DuplicateKey | `_id` or unique-index violation |

## Known semantic gaps (consolidated)

1. Type bracketing / cross-type comparison and sort order is
   best-effort (SQLite storage classes vs BSON type order).
2. `true == 1` equality leakage (Python/SQLite bool-int equivalence).
3. Update responses report `n == nModified`.
4. Insert batches are not atomic per-document-error semantics: one
   bad document fails the command (MongoDB continues past individual
   errors with `ordered: false`).
5. Documents written as raw SQL text (bypassing the codec) are read
   leniently; extJSON wrapper objects in such text can be ambiguous
   on the SQL query path.
6. Regex = Python `re`, not PCRE.
7. No implicit database creation; no sessions, transactions,
   retryable writes, or multi-document ACID (out of scope by
   decision).
8. Aggregation stages and `distinct` value extraction run in Python
   over materialized documents; very large result sets are bounded
   by memory, not by a storage-side cursor.
9. `listIndexes` only reports indexes created through the MongoDB
   frontend; same-name/different-spec index conflicts are not
   detected.

## Wire limits

`maxBsonObjectSize` 16 MiB, `maxMessageSizeBytes` 48,000,000,
`maxWriteBatchSize` 100,000 advertised. BSON types outside the
supported set (Decimal128, undefined, DBRef, symbol, internal
timestamp, javascript code with or without scope, min/max key) are
refused loudly at decode time (BadValue).
