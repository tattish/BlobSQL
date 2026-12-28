# MongoDB wire protocol frontend — design

Status: **design** (not implemented). Effort estimate: **4-8 weeks** for a
useful subset (pymongo does real CRUD + basic aggregation); driver-GUI
compatibility (mongosh, Compass) is explicitly out of scope — open-ended,
the same trap as pgAdmin's browser tree.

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

**Wire version is the phase-0 decision gate.** Candidates: wire 8-17
(MongoDB 4.2-6.0). Too new → drivers enable retryable writes, `$clusterTime`,
sessions, and send commands we don't implement; too old → current pymongo
refuses to connect. The spike determines the minimum current pymongo
accepts and the maximum we can honor; report the lowest workable version.
Drivers also send client metadata and possibly `speculativeAuthenticate`
in `hello` — ignore both; auth proceeds via `saslStart`.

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

| Phase | Scope | Effort | Exit criteria |
|---|---|---|---|
| 0 — spike | BSON codec, OP_MSG framing, `hello`/`buildInfo`/`ping`, trust auth | 3-5 d | pymongo connects, `ping` ok; **wire-version decision gate settled** |
| 1 — CRUD | insert/find/update/delete, `_id`, cursors, list commands, flat-doc operators | 5-10 d | pymongo `insert_many`/`find`/`update_one`/`delete_many` roundtrip |
| 2 — query depth | nested docs, arrays, `$regex`, projections, update operators, upsert | 5-10 d | operator test matrix green vs pymongo |
| 3 — aggregation | pipeline subset on the ephemeral copy | 5-10 d | `$match/$group/$sort/$unwind` pipelines match pymongo results |
| 4 — indexes+admin | createIndexes, count/distinct/findAndModify, drop commands | 3-5 d | indexed queries use the SQLite index; admin commands ok |

**Gate after phase 0**: if no candidate wire version satisfies current
pymongo without pulling in unimplemented command surface, stop and
reassess before spending phase-1 effort. Total to "pymongo does real
work": **4-8 weeks** (20-40 person-days).

## Risks and mitigations

1. **Wire-version negotiation** (biggest unknown) — phase-0 spike with
   real pymongo before any further commitment; report the lowest
   workable version; never advertise sessions/replica set/sharding.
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
6. **Namespace sharing with pgwire** — see Open questions.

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

## Open questions (input needed)

1. **Wire version target** — settled by the phase-0 spike; confirm the
   pymongo version we test against (latest 4.x in WSL).
2. **Namespace sharing**: should a MongoDB collection be visible to
   pgwire as a table `(_id, doc)` in the same database, or should mongo
   databases live in a separate container/prefix? Recommendation: shared
   namespace with the mapping documented — one store, two dialects — but
   it needs your call.
3. **Auth**: is trust mode acceptable for the first release, with SCRAM
   later, or is auth a day-one requirement?
4. **Multi-document transactions**: confirm out of scope (single-document
   atomicity only); drivers' transaction API would fail cleanly.
5. **Aggregation depth**: is the phase-3 subset enough, or is `$lookup`
   a day-one requirement?
