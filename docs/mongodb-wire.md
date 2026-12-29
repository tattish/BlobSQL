# MongoDB wire protocol frontend — design

Status: **phases 0-4 done** (BSON codec, OP_MSG + legacy OP_QUERY
framing, handshake, CRUD, query depth, aggregation pipeline subset,
indexes + admin commands; pymongo 4.20.3 does real CRUD + operators +
aggregation + indexing/admin — phase-4 exit criteria met). The
user-facing supported/not-supported contract lives in
[mongodb-commands.md](mongodb-commands.md).
Effort estimate: **4-8 weeks** for a
useful subset (pymongo does real CRUD + basic aggregation); driver-GUI
compatibility (mongosh, Compass) is explicitly out of scope — open-ended,
the same trap as pgAdmin's browser tree.

## Decisions (resolved with the user)

1. **Namespace**: one shared namespace per container — a MongoDB
   collection is the SQLite table `(_id BLOB PRIMARY KEY, doc TEXT)` in
   the same database pgwire serves, so the same store is queryable three
   ways: MongoDB wire, pgwire, and direct SQLite. Namespace/tablespace
   per container can be introduced later; for now one namespace handles
   all three.
2. **Auth**: second-level problem — first slices go for functionality
   (trust mode, no auth); SCRAM-SHA-256 via `saslStart`/`saslContinue`
   (reusing `scram.py`) comes later.
3. **Multi-document ACID transactions**: out of scope (single-document
   atomicity only); drivers' transaction API fails cleanly.
4. **Aggregation depth**: the phase-3 subset is enough for now;
   `$lookup` is deferred, documented, with a plan for later
   implementation.

## Goals

- Speak the MongoDB wire protocol (OP_MSG + BSON) well enough that
  **pymongo** — and drivers of its generation — can connect, authenticate,
  and do real work: CRUD, cursors, indexes, and an aggregation subset.
- **No sharding, no replication**: no mongos routing, no replica sets, no
  oplog, no change streams. The `hello` response must not advertise
  `setName`, `hosts`, or `msg: isdbgrid`, or drivers attempt discovery.
- **Compute on the ephemeral side only**: queries and aggregation run as
  SQL on the locally materialized copy (the same read path pgwire uses);
  nothing is pushed to the object store. Durability remains entirely the
  object store's (write session + lease + manifest CAS, WAL mode optional,
  exactly like pgwire writes).
- Stdlib-only runtime, Python 3.13 — the BSON codec is ours, like
  `snappy.py` is ours. pymongo is a dev-only test dependency (WSL), the
  same precedent as duckdb/cramjam.

## Non-goals

- mongosh / Compass / Atlas tooling compatibility (deep metadata commands,
  open-ended).
- Multi-document ACID transactions (drivers' `txnNumber`/sessions) —
  single-document atomicity only; see Open questions.
- Capped collections, TTL indexes, change streams, GridFS, text search.
- Decimal128 BSON type (complex encoding) — refused loudly if encountered.
- Wire-protocol compression (OP_COMPRESSED) — simply not advertised;
  drivers then send uncompressed.

## Architecture

```
pymongo ──OP_MSG/BSON──▶ MongoHandler ──MQL→SQL──▶ SQLite (local materialized copy)
                            │                        ▲
                            │  reuse:                │ Reader / snapshot cache (reads)
                            │  Backend.resolve       │ WriteSession + lease +
                            │  Backend.authorize     │ manifest CAS (writes)
                            │  check_password etc.   │
                            ▼                        │
                       Server (handler-agnostic,      │
                       one thread per connection) ────┘
```

- **Frontend plug-in**: `Server` takes any `handler_cls(sock, backend)`;
  the CLI already has `--protocol` with a handler dict
  (`{"pgwire": PGHandler}`) and help text "further dialects planned".
  Adding `"mongodb": MongoHandler` is a one-line CLI change; both
  protocols can be served side by side on different ports.
- **Routing**: `mongodb://host:port/<db>` maps to `Backend.resolve(<db>)`
  — the same database routing pgwire uses (single-container mode or
  instance mode). Auth reuses `Backend.authorize` / `check_password` /
  `scram_verifier`.
- **Storage model**: MongoDB *database* → blobsql database; *collection* →
  one SQLite table `(_id BLOB PRIMARY KEY, doc TEXT)` where `doc` is the
  JSON document. Verified on our SQLite 3.55: `json_extract`, `json_each`,
  `->>` all work, so MQL filters translate to `WHERE` over
  `json_extract(doc, '$.path')`. ObjectId → 12-byte blob (same codec
  pattern as uuid → blob16 in `serve/codecs.py`).
- **Indexes**: `createIndexes` → SQLite index on a `json_extract`.
  expression (or a generated column + index for heavier paths);
  `listIndexes` reads `PRAGMA index_list`.
- **Reads** run on the read path (no lease, snapshot cache); **writes**
  run in one write session per batch/command, lease held, one manifest
  CAS per commit — batched exactly like COPY is today. WAL mode
  (`serve --wal`) applies unchanged.

## Wire protocol subset

### Framing

- 16-byte header: `int32 messageLength, int32 requestID, int32 responseTo,
  int32 opCode`. OP_MSG (2013) for everything; legacy OP_QUERY handshake
  only if the phase-0 spike shows old drivers need it.
- OP_MSG body: `int32 flagBits`, then sections. **Kind 0** = body document;
  **kind 1** = document sequence (`int32 size`, cstring identifier, then
  concatenated BSON documents) — **required**: pymongo uses kind-1
  sequences for bulk `insert`/`update`/`delete`.
- flagBits: `checksumPresent` (bit 0) refused/ignored (we never request
  it); `moreToCome` (bit 1) — exhaust cursors deferred; unknown bits
  ignored.

### BSON codec (own module, e.g. `serve/bson.py`)

Phase-1 types: double, string, document, array, binary (subtype 0x00 +
0x04 uuid), ObjectId, bool, UTC datetime, null, int32, int64, regex
(options as cstring). Deferred/refused: decimal128, JS code, symbol,
DBRef, min/max key, timestamp (internal). Unknown type byte → clean
error, never silent misparse. Round-trip tests against pymongo's BSON
(dev-only) as the oracle, like the snappy cramjam validation.

### Handshake (`hello`, legacy `isMaster` alias accepted)

Response fields: `ok: 1`, `isWritablePrimary: true` (+ legacy `ismaster`),
`helloOk: true`, `minWireVersion` / `maxWireVersion`, `maxBsonObjectSize:
16777216`, `maxMessageSizeBytes: 48000000`, `maxWriteBatchSize: 100000`,
`localTime`, `connectionId`. **Omit** `logicalSessionTimeoutMinutes`
(disables driver sessions/lsid), `setName`/`hosts` (no replica set),
`msg` (no sharding), `compression` (no OP_COMPRESSED).

**Wire version is the phase-0 decision gate — SETTLED by the spike**
(pymongo 4.20.3 in WSL, latest 4.x). Findings:

- Current pymongo refuses `maxWireVersion` < 9 (MongoDB 4.4) with
  `ConfigurationError`; connect + `ping` validated at every range from
  8..9 up to 8..25.
- **Advertised range: min 8, max 13 (MongoDB 4.2-5.0)** — above the
  current-driver minimum, well below the newest wire versions, so
  drivers enable the least extra command surface.
- The legacy OP_QUERY initial handshake on `admin.$cmd` is **required**
  (current drivers still use it for the first `hello`/`isMaster`) and
  is implemented; after `helloOk: true` drivers switch to OP_MSG.
- Gate passed: pymongo connects, `ping` and `hello` succeed, topology
  resolves to Single (standalone) with no replica-set discovery.

### Auth

- Phase 0: `trust` mode (no auth) — pymongo connects with no credentials.
- Later: SCRAM-SHA-256 (reuse `scram.py` crypto core) and SCRAM-SHA-1 via
  `saslStart`/`saslContinue` commands. MongoDB specifics to add: username
  escaping (`=` → `=3D`, `,` → `=2C`) and SASLprep.

### Sessions tolerance

Drivers may attach `lsid`, `$clusterTime`, `txnNumber`, `stmtId`,
`readConcern`, `writeConcern` to any command. Policy: ignore unknown
top-level fields; since we never advertise `logicalSessionTimeoutMinutes`
and report a conservative wire version, well-behaved drivers won't send
most of these. `writeConcern: {w: "majority"}` is accepted and treated as
the manifest CAS (our only durability).

### Errors

`{ok: 0, errmsg, code, codeName}`. Map the common codes: NamespaceNotFound
(26), DuplicateKey (11000, on `_id` conflict), BadValue (2), Unauthorized
(13), CommandNotFound (59), InternalError (1).

### Cursors

`find`/`aggregate` return `{cursor: {id, ns, firstBatch}}`; server-side
cursor state lives in a per-connection dict (like pgwire portals);
`getMore` (batchSize respected) and `killCursors` complete the protocol.
Cursor lifetime bound to the connection; no server-side timeouts initially.

## Command → engine mapping

Collection `c` is table `c(_id BLOB PRIMARY KEY, doc TEXT)`. Filter
translation (MQL → SQL WHERE over `json_extract(doc, '$.path')`):

| MQL | SQL |
|---|---|
| `{a: 1}` | `json_extract(doc,'$.a') = 1` |
| `{a: {$gt: 5}}` | `json_extract(doc,'$.a') > 5` |
| `{a: {$in: [...]}}` | `... IN (...)` |
| `{a: {$exists: false}}` | `json_type(doc,'$.a') IS NULL` |
| `{$and: [...]}` / `{$or: [...]}` | `AND` / `OR` |
| `{"a.b": 1}` | `json_extract(doc,'$.a.b') = 1` |
| `{"a.0": 1}` | `json_extract(doc,'$.a[0]') = 1` |
| `{a: {$regex: "^x"}}` | registered `REGEXP` function |
| `{a: {$elemMatch: {...}}}` | `EXISTS (SELECT 1 FROM json_each(doc,'$.a') WHERE ...)` |

Commands by phase:

- **Phase 1**: `insert` (server generates ObjectId `_id` when absent;
  kind-1 document sequences), `find` (filter, projection, sort, skip,
  limit, batchSize), `update` (`$set`/`$unset` via `json_set`/
  `json_remove`; replacement style), `delete`, `getMore`, `killCursors`,
  `listDatabases`, `listCollections`, `ping`, `buildInfo`, `endSessions`
  (no-op ok).
- **Phase 2**: nested/array operators (`$elemMatch`, `$all`, `$size`),
  `$regex`, update operators (`$inc`, `$push`, `$pull`, `$addToSet`),
  upsert, multi-update, inclusion/exclusion projections.
- **Phase 3** (aggregation, ephemeral side): `$match`→WHERE, `$project`→
  SELECT of `json_extract` paths, `$group`→GROUP BY with `sum`/`avg`/
  `min`/`max`/`first`/`last`/`count`/`push` (`json_group_array`)/
  `addToSet`, `$sort`/`$skip`/`$limit`, `$unwind`→`json_each` join,
  `$count`, `$addFields`/`$set`→`json_set`. `$lookup`→LEFT JOIN later in
  the phase. `$facet`/`$graphLookup`/`$out`/`$merge` out of scope.
- **Phase 4**: `createIndexes`/`listIndexes`/`dropIndexes`, `count`,
  `distinct`, `findAndModify` (SQLite `RETURNING`, 3.35+), `dropDatabase`,
  `createCollection`, `drop`.

**Known semantic gap — type bracketing**: MongoDB orders comparison
across BSON types (numbers < strings < objects < arrays ...); SQLite
compares by storage class, which differs. Mitigation: `json_extract`
returns typed values and most real filters are same-type; cross-type
filters are documented as best-effort. Validate against pymongo in tests.

## Phased plan

| Phase | Scope | Effort | Exit criteria | Status |
|---|---|---|---|---|
| 0 — spike | BSON codec, OP_MSG framing, `hello`/`buildInfo`/`ping`, trust auth | 3-5 d | pymongo connects, `ping` ok; **wire-version decision gate settled** | **done** (this slice; gate passed, wire 8..13 advertised) |
| 1 — CRUD | insert/find/update/delete, `_id`, cursors, list commands, flat-doc operators | 5-10 d | pymongo `insert_many`/`find`/`update_one`/`delete_many` roundtrip | **done** (this slice; see "Phase 1 as implemented" below) |
| 2 — query depth | nested docs, arrays, `$regex`, projections, update operators, upsert | 5-10 d | operator test matrix green vs pymongo | **done** (this slice; see "Phase 2 as implemented" below) |
| 3 — aggregation | pipeline subset on the ephemeral copy | 5-10 d | `$match/$group/$sort/$unwind` pipelines match pymongo results | **done** (this slice; see "Phase 3 as implemented" below) |
| 4 — indexes+admin | createIndexes, count/distinct/findAndModify, drop commands | 3-5 d | indexed queries use the SQLite index; admin commands ok | **done** (see "Phase 4 as implemented" below; full command reference in [mongodb-commands.md](mongodb-commands.md)) |

**Gate after phase 0**: PASSED (see the wire-version findings above) —
current pymongo connects and pings against the advertised range, so
phase-1 effort is justified. Total to "pymongo does real work":
**4-8 weeks** (20-40 person-days), phase 0 spent.

## Phase 1 as implemented (deviations and gaps)

CRUD landed in `serve/mql.py` (MQL->SQL translator + Extended JSON
storage codec) and `serve/mongowire.py` (command handlers), tested by
`tests/test_mongodb_crud.py` (21 tests) plus a dev-only pymongo 4.20.3
integration run (24 checks, all passing: insert_many/find/update_one/
replace_one/delete_one/delete_many, sort/skip/limit/projection, dot
notation, duplicate-key error mapping, datetime/binary/ObjectId
round-trips, list commands, driver-side getMore batching).

- **Storage**: documents are stored as *relaxed* Extended JSON v2
  text (ObjectId -> `{"$oid": hex}`, datetime -> `{"$date": ISO-ms}`
  ms-precision, binary -> `{"$binary": ...}`, regex ->
  `{"$regularExpression": ...}`; numbers/strings/bools/null stay
  native JSON so `json_extract` comparisons work directly). The `_id`
  column stores ObjectIds as 12 raw bytes, other _id types as their
  Extended JSON text (same encoding on the query side, so equality
  lookups match).
- **Databases must exist** (created on the SQLite/CLI side per the
  shared-namespace decision); an unknown `$db` answers
  NamespaceNotFound (26). There is no implicit database creation yet.
- **Collections are created implicitly on first insert**
  (`CREATE TABLE IF NOT EXISTS` in the same write session), like
  MongoDB. find/update/delete on a missing collection return empty
  results / zero counts, not errors.
- **Filter operators implemented** (phase 1): equality (incl.
  `{f: null}` matching null *and* missing), `$gt/$gte/$lt/$lte/$ne`
  ($ne also matches missing), `$in`, `$exists`, `$and`/`$or`/`$nor`,
  dot notation (`a.b`, `a.0` -> `$.a[0]`), `_id` column comparisons,
  and wrapper sub-path comparison for ObjectId/datetime/binary values.
  `$regex`/`$elemMatch`/`$all`/`$size` and subdocument/array equality
  arrived in phase 2 (see below); anything still unsupported raises a
  clean BadValue (2).
- **update**: `$set`/`$unset` and replacement style (phase 1);
  `$inc`/`$push`/`$pull`/`$addToSet`, multi and upsert arrived in
  phase 2 (see below). Gaps: `n == nModified`, and insert batches are
  atomic (see below).
- **insert batches are atomic** (one write session, all-or-nothing)
  where MongoDB ordered inserts keep the earlier successes on error.
- **Projection** is inclusion/exclusion with dotted path support
  (dotted paths arrived in phase 2); mixing inclusion and exclusion
  (except `_id: 0`) is refused.
- **Cursors** are per-connection with no server-side timeouts;
  `getMore` on a dead cursor answers CursorNotFound (43).
- **collation** is refused (BadValue) rather than silently ignored;
  other unknown top-level fields (lsid, readConcern, writeConcern...)
  are ignored per the sessions-tolerance policy.
- **Error handling**: unexpected exceptions (e.g. sqlite
  OperationalError) map to InternalError (1) - the connection is
  never dropped on a command error.
- **Known semantic gaps** (documented, not fixed): bool compares
  equal to int (SQLite JSON extracts true/false as 1/0); cross-BSON-
  type comparison ordering (type bracketing) is best-effort; a stored
  single-key `{"$oid": ...}`-shaped user document reads back as an
  ObjectId (the same ambiguity real drivers have with Extended JSON).

## Phase 2 as implemented (deviations and gaps)

Query depth landed in `serve/mql.py` + `serve/mongowire.py`, tested by
`tests/test_mongodb_crud.py` (phase-2 tests) plus a dev-only pymongo
4.20.3 integration run (19 checks, all passing: create_collection,
$regex with options and BSON-compiled patterns, $elemMatch/$all/$size,
subdocument equality, dotted projection, $inc/$push/$addToSet/$pull/
$each, update_many, upsert both directions).

- **$regex** runs through a `regexp(pattern, value)` function
  registered on every read and write connection; MongoDB options map
  to Python inline flags (i/m/s/x; `u` ignored, `l` refused). Python
  `re` is close to PCRE for common patterns (documented gap);
  non-string fields never match; invalid patterns are refused at
  translation time with BadValue.
- **$elemMatch/$all/$size** translate to `json_each` subqueries with
  a `json_type = 'array'` guard (non-array fields never match).
  `$elemMatch` supports both field conditions and operator conditions
  on the element itself. `$all` supports scalar elements (document/
  array elements refused cleanly).
- **Exact subdocument/array equality** compares JSON text
  (order-sensitive, like MongoDB); documents written outside this
  frontend with different formatting may not match (documented gap).
- **Dotted projections** (inclusion and exclusion) are supported.
- **Updates unified on a fetch-transform-update path** inside the
  command's write session (deviation from the phase-1 pure-SQL
  json_set approach): one lease + one manifest CAS per command, so
  the read-modify-write is safe. Operators: $set/$unset/$inc/$push/
  $addToSet (with $each)/$pull (equality, operator and subdocument
  conditions), replacement style (now properly refuses _id changes).
  Update specs are validated upfront even when nothing matches.
- **multi-update and upsert** implemented; upsert builds the base
  document from the query's equality fields, honors a queried `_id`,
  generates an ObjectId otherwise, and creates a missing collection.
  Response carries `upserted: [{index, _id}]`.
- **create command** (user-requested addition): `create` maps to
  SQLite `CREATE TABLE (_id BLOB PRIMARY KEY, doc TEXT)` in the same
  namespace — the collection is immediately visible to pgwire/SQLite.
  Existing collection -> NamespaceExists (48); capped/size/max/
  timeseries/clusteredIndex/expireAfterSeconds options refused.
- Gaps carried forward: `n == nModified` (every matched doc is
  rewritten), atomic insert batches, bool==int comparison, type
  bracketing best-effort, extJSON wrapper ambiguity, databases must
  exist (no implicit database creation).

## Phase 3 as implemented (deviation + gaps)

Aggregation landed in `serve/aggregate.py` (pipeline execution) +
`matches_filter` in `serve/mql.py` (Python-side filter semantics) +
the `aggregate` command in `serve/mongowire.py`, tested by
`tests/test_mongodb_aggregate.py` (13 tests) plus a dev-only pymongo
4.20.3 integration run (7 checks, all passing: $match/$group/$sort,
all accumulators, $unwind+$group, $unwind preserve + $addFields +
$project + $count, $skip/$limit, driver-side batching, $lookup
refused cleanly).

- **DEVIATION — stages run in Python, not SQL.** The original design
  mapped $group to GROUP BY and $unwind to json_each joins. Stages
  now execute in Python over documents fetched through the read path
  (same precedent as phase 2 moving updates to fetch-transform):
  exact MongoDB semantics for $group/$unwind/$project combinations
  are far easier to guarantee, and the ephemeral-side constraint is
  unchanged — all compute happens on the locally materialized copy.
  Leading `$match` stages are additionally pushed down as a SQL WHERE
  pre-filter (they still run in Python for exact semantics; the SQL
  side only narrows the fetch).
- **Stages**: $match (full phase-1/2 operator set via the Python
  matcher), $project (inclusion/exclusion/dotted + field-path and
  literal computed fields), $addFields/$set, $group ($sum/$avg/
  $min/$max/$first/$last/$count/$push/$addToSet, null and compound
  _id keys), $sort (multi-key, missing-first), $skip/$limit, $unwind
  (preserveNullAndEmptyArrays, includeArrayIndex, non-array scalars
  pass through like MongoDB), $count. Results batch out through the
  same cursor mechanism as find (getMore/killCursors work).
- **Refused cleanly (BadValue)**: $lookup (deferred by decision),
  $facet, $graphLookup, $out, $merge, expression operators ($add,
  $concat, ...), unknown stages. Stage names are validated before any
  data is fetched.
- **Gaps**: cross-type $sort/$min/$max ordering is best-effort
  (type-name fallback — the type-bracketing gap); $sum/$avg ignore
  non-numeric values; $push skips null-valued fields (missing vs null
  indistinguishable after expression evaluation); expression
  operators are not implemented.

## Phase 4 as implemented (deviations and gaps)

Indexes and admin commands landed in `serve/mongowire.py` (+
`key_from_path` in `serve/mql.py`), tested by
`tests/test_mongodb_admin.py` (12 tests) plus a dev-only pymongo
4.20.3 integration run (16 checks, all passing: count_documents /
estimated_document_count, distinct incl. array flattening,
create_index/list_indexes/drop_index, unique-index enforcement via
DuplicateKeyError, find_one_and_update old/new/upsert,
find_one_and_delete, create_collection/drop_collection,
drop_database). The full supported/not-supported contract is
documented in [mongodb-commands.md](mongodb-commands.md).

- **Indexes** are SQLite expression indexes on
  `json_extract(doc, '<path>')` terms (ASC/DESC honored), created in
  the same namespace — usable by direct SQLite and pgwire too.
  `unique: true` maps to `CREATE UNIQUE INDEX` (enforced; multiple
  NULLs don't collide). The `_id` key is served by the PRIMARY KEY.
  `listIndexes` synthesizes the `_id_` spec and parses our own
  generated index SQL back from `sqlite_master`
  (`_parse_index_sql` + `key_from_path`, the inverse of
  `_json_path`); indexes created by other means are skipped
  (documented gap). Same-name re-create is a no-op; same-name /
  different-spec conflicts are not detected (documented gap).
  Sparse/TTL/partial/collation/hidden/wildcard options are refused
  (BadValue).
- **count** runs as `SELECT COUNT(*)` over a subquery honoring
  `query`/`skip`/`limit`; missing collection → `n: 0`. (pymongo's
  `count_documents` actually goes through the phase-3 aggregation
  path; `estimated_document_count` uses this command.)
- **distinct** extracts values Python-side (json_extract cannot
  distinguish extJSON wrapper objects from plain JSON text) with the
  query filter pushed down as a SQL pre-filter; array fields
  contribute their elements, like MongoDB.
- **findAndModify** runs in one write session: SELECT the target
  (query + sort, LIMIT 1), then update or remove, returning the old
  document (default) or the new one (`new: true`), with `fields`
  projection and upsert following the update command's base-doc
  rules. The design mentioned SQLite RETURNING; fetch-transform was
  kept for consistency with the update path (same precedent as
  phase 2/3).
- **drop** → `DROP TABLE` (missing → NamespaceNotFound 26);
  **dropDatabase** → `Container.delete_database` (whole chain marked
  deleted, blocks queued for cleanup), with the handler's cached
  connection state for that database dropped.
- New error code: `IndexNotFound` (27) for `dropIndexes` with an
  unknown name.

## Risks and mitigations

1. **Wire-version negotiation** (biggest unknown) — RESOLVED by the
   phase-0 spike: pymongo 4.20.3 requires maxWireVersion >= 9; we
   advertise 8..13. Never advertise sessions/replica set/sharding.
2. **MQL→SQL translation long tail** — every operator is a case;
   `$elemMatch` through arrays is the fiddliest. Mitigation: operator
   matrix tests against pymongo as oracle; refuse unsupported operators
   with a clean error instead of wrong results.
3. **Type bracketing / comparison semantics** — documented gap above;
   same-type filters (the common case) are exact.
4. **BSON fidelity** — Decimal128 refused; unknown types error loudly;
   round-trip fuzz vs pymongo's BSON in dev tests.
5. **Performance** — `json_extract` scans are slower than native columns;
   mitigation is phase-4 indexes on JSON paths. Bulk loads map to the
   same write-session batching as COPY (see docs/bulk-load.md); block
   size finding applies unchanged.
6. **Namespace sharing with pgwire** — RESOLVED (shared namespace,
   one store three dialects); a MongoDB collection is visible to
   pgwire/SQLite as the table `(_id, doc)`.

## Reuse inventory (what lowers the cost)

- `Server` (handler-agnostic), `Backend.resolve`/`authorize`/
  `check_password`/`scram_verifier`, CLI `--protocol` handler dict.
- Write path: `WriteSession`, lease, manifest CAS, WAL mode — unchanged.
- Read path: `Reader`, snapshot cache, block cache — unchanged.
- `scram.py` crypto core (SCRAM-SHA-256 server session).
- `codecs.py` pattern for type codecs (ObjectId → blob12).
- `snappy.py` precedent: owning a format codec, stdlib-only, validated
  against a dev-only oracle library.
- Test pattern: raw-socket client helper (PGClient) → a `MongoClient`
  test helper speaking OP_MSG; pymongo as dev-only WSL dependency for
  integration tests, like duckdb/cramjam.

## Testing strategy

- Unit: BSON round-trip (oracle: pymongo BSON, dev-only), MQL→SQL
  translator table tests, OP_MSG framing tests.
- Wire: `MongoClient` test helper over raw sockets (handshake, CRUD,
  cursors, error codes) — mirrors tests/test_pgwire.py.
- Integration (WSL, dev-only pymongo): connect, CRUD roundtrip,
  aggregation results compared against a real MongoDB? No — against
  pymongo-computed expectations; durability test identical in spirit to
  pgwire's: write through the server, read straight from the container
  bypassing the server.
- Full existing suite must stay green (the frontend is additive).

## Open questions (resolved)

1. **Wire version target** — settled by the phase-0 spike; pymongo
   latest 4.x in WSL is the test target.
2. **Namespace sharing** — RESOLVED: shared namespace, one store two
   (three) dialects; see Decisions above.
3. **Auth** — RESOLVED: trust mode first, SCRAM later; see Decisions.
4. **Multi-document transactions** — RESOLVED: out of scope.
5. **Aggregation depth** — RESOLVED: phase-3 subset, `$lookup`
   deferred with documentation.
