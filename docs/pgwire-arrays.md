# User-facing array and json/jsonb types (pgwire) — design

Status: **phases 1-4 implemented** (text + binary arrays end to end,
plus the SQL surface: subscripts, ANY/ALL comparisons, unnest in FROM,
ARRAY[] literals, @>/<@/&& operators, and 17 registered array
functions; commits 72f797a, 055c960, 448d9a7, and the phase-4 json/jsonb
slice). Phase 5 (polish) remains design. Remaining effort: **~1-2 days**.

Context: this follows the finding that PostgreSQL arrays can be stored
as JSON text in SQLite (JSON1 verified on our SQLite 3.55:
`json_extract`, `json_each`, `->>`), but that storage is only one of
three layers — SQL *syntax* needs a rewrite pass and the *wire format*
is PostgreSQL's own, not JSON.

## Goals

- Users can declare array columns (`CREATE TABLE t (a int[], b text[])`),
  insert and query them with PostgreSQL syntax and wire formats, and see
  correct type OIDs in results and the catalog.
- Users can declare `json`/`jsonb` columns and use the common operators
  (`->`, `->>`, `@>`).
- Both text and binary wire formats work for parameters, results, and
  COPY, so psycopg/duckdb-style clients roundtrip arrays without
  degradation.
- Stdlib-only runtime; codecs follow the existing `serve/codecs.py`
  pattern.

## Non-goals

- Composite types, domains, enums, ranges, custom types, arrays of
  composites.
- GiST/GIN indexes (SQLite expression indexes on `json_extract` paths
  are the index story — phase 5 note).
- Multidimensional rectangularity enforcement (PG requires rectangular
  arrays; JSON nested arrays are not checked — documented difference).
- Array slices (`arr[1:3]`) in phase 3 — stretch goal, listed as open
  question.
- Changing behavior of *existing* databases: see "Behavior change"
  below.

## Storage model

- Array column → SQLite TEXT column holding **JSON** (e.g. `[1,2,3]`,
  `["a","b"]`, nested arrays for multidimensional). JSON is the internal
  lingua franca because SQLite's JSON functions operate on it; the wire
  codecs convert JSON ↔ PostgreSQL literals at the edges.
- `json`/`jsonb` column → TEXT column holding the JSON text as given.
  PG normalizes jsonb (key order, whitespace); we store as-given —
  documented semantic difference, see Open questions.
- NULL array vs empty array: SQL NULL stays NULL; `'{}'` is the empty
  array (JSON `[]`). Distinct, as in PG.

## Declared-type parsing (must precede scalar matching)

Today `_DECL_TYPES` matches substrings in order, so `int[]` currently
matches `"INT"` and is **mis-mapped to scalar int8**. Array detection
must run first:

1. Normalize the declared type: strip a trailing array suffix —
   `[]`, `[N]` (size hint ignored, as PG does), `ARRAY`, `ARRAY[N]`,
   with optional whitespace — repeatedly for multidimensional
   (`int[][]`).
2. Map the base type through the existing `_DECL_TYPES` table.
3. Look up the array typname/OID from a new array-type table (below).

Same normalization feeds `_decl_to_typname` (catalog), `_decl_to_oid`
(result OIDs), and `_table_column_oids` (binary COPY decode).

## Type and OID table

Element types in scope for phase 1 (the wire-safe scalar set plus
uuid): bool, bytea, int2, int4, int8, float4, float8, text, varchar,
uuid. Array OIDs (PostgreSQL conventions):

| Element | OID | Array OID | Array typname |
|---|---|---|---|
| bool (16) | 16 | 1000 | `_bool` / `bool[]` |
| bytea (17) | 17 | 1001 | `bytea[]` |
| int2 (21) | 21 | 1005 | `int2[]` |
| int4 (23) | 23 | 1007 | `int4[]` |
| int8 (20) | 20 | 1016 | `int8[]` |
| text (25) | 25 | 1009 | `text[]` |
| varchar (1043) | 1043 | 1015 | `varchar[]` |
| float4 (700) | 700 | 1021 | `float4[]` |
| float8 (701) | 701 | 1022 | `float8[]` |
| uuid (2950) | 2950 | 2951 | `uuid[]` |
| json (114) | 114 | 199 | `json[]` (phase 4) |
| jsonb (3802) | 3802 | 3807 | `jsonb[]` (phase 4) |

Other element types (numeric, date, timestamp...) join when their
scalar codecs land — the array codec is element-codec-agnostic: it
frames elements and delegates each element to the element codec.

Catalog: `pg_type` gains rows per array type (`typlen = -1`,
`typelem =` element OID, `typcategory = 'A'`, `typname = '_int8'`
style); `information_schema.columns.data_type` reports `ARRAY`;
`pg_attribute.atttypid` reports the array OID.

## Wire codecs

### Text format

PG array literal: `{1,2,3}`, `{"a","b\"c"}`, `{NULL,1}`, nested
`{{1,2},{3,4}}`, optional explicit bounds prefix `[0:2]={1,2,3}`
(accepted, bounds ignored — we always report lower bound 1).
Parser rules: unquoted `NULL` (case-insensitive) is null; double-quoted
elements with `\"` and `\\` escapes; whitespace between tokens ignored.
Encoder produces the canonical form (quote only when needed).

- Bind params (text): literal → JSON text bound into SQLite.
- Results (text): JSON text → literal per the column OID.
- COPY text: the field value is the literal with COPY-level backslash
  escaping on top — parse order is COPY-unescape first, then array
  literal parse (and reverse on encode). Must be tested explicitly;
  double-escaping is the classic bug here.

### Binary format

`int32 ndim`, `int32 flags` (bit 0 = has-null), `int32 element OID`,
then per dimension `int32 length, int32 lower bound`, then elements as
`int32 length (-1 = NULL)` + element bytes in the element type's binary
format. Encoder always writes ndim=1 (or actual ndim for nested JSON
arrays), lower bound 1.

- Bind params (binary), results (binary), and binary COPY fields all
  use this framing; elements delegate to the element codec
  (`decode_param(raw, 1, elem_oid)` / `_encode_binary_value`).
- jsonb binary specifically: single version byte `1` + the JSON text
  (PG's jsonb send/recv format) — trivial once text jsonb works.

### OID gates (must land together with the codecs)

- `_WIRE_SAFE_OIDS` (serve/__init__.py) gains the array OIDs and
  114/3802 — otherwise result OIDs fall back to value inference, which
  would see the JSON string and report `text`.
- `_BINARY_COPY_OIDS` (pgwire.py) gains them when binary decode lands.
- Value-inference fallback limitation: array columns selected through
  unresolvable query shapes (joins, expressions) infer `text` and
  return JSON text instead of a literal — documented; resolvable
  single-table shapes get correct OIDs via `_declared_col_oids`.

## SQL surface (phase 3 — the long tail)

A **quote-aware** rewrite pass (scanner pattern from `translate_params`,
not the regex-based `rewrite_sql`, which today rewrites inside string
literals — its own docstring admits this) translates PG array syntax
to SQLite JSON equivalents before execution:

| PG syntax | Rewrite |
|---|---|
| `arr[1]` (1-based) | `json_extract(arr, '$[0]')` |
| `arr[1:3]` | stretch: registered slice function |
| `x = ANY(arr)` / `= ALL(arr)` | `EXISTS / NOT EXISTS (SELECT 1 FROM json_each(arr) WHERE value ... )` |
| `unnest(arr)` (SELECT/FROM) | `json_each(arr)` |
| `ARRAY[1,2,3]` literal | JSON text literal |
| `a \|\| b`, `array_append` etc. | registered functions over JSON text |
| `a @> b`, `a <@ b`, `a && b` | registered containment/overlap functions + operator rewrite |
| `->`, `->>`, `#>`, `#>>` (jsonb) | `json_extract` / `->>` |

Registered per-connection functions (pattern: `_prepare_conn`):
`array_length`, `array_upper`, `array_lower`, `cardinality`,
`array_position`, `array_to_string`, `string_to_array`, `array_cat`,
`array_append`, `array_prepend`, `array_remove`, containment/overlap.
Unsupported shapes → clean `0A000` error, never wrong results.

**Semantic gaps to document**: type bracketing (PG orders comparisons
across types; SQLite compares by storage class — same-type comparisons,
the common case, are exact); 1-based vs 0-based indexing handled by the
rewriter; multidimensional rectangularity unchecked.

## Phase 3 as implemented (deviations from the table above)

The rewrite pass lives in `serve/arraysql.py` (quote-aware tokenizer;
strings and comments are single tokens, so rewrites never touch
literals). Hooked in at the end of `rewrite_sql` (lazy import - 
arraysql imports serve for error classes) and applied to every client
statement; DDL (CREATE/ALTER/DROP) passes through untouched. Functions
register in `_prepare_conn`, so every read/write/tx connection has
them. Scope decisions made during implementation:

- **`= ANY(a)`** -> `IN (SELECT value FROM json_each(arr_json(a)))`;
  other comparisons via min/max subqueries (`x < ANY(a)` ->
  `x < (SELECT max(value) ...)`, ALL with min/max swapped).
  **`= ALL(a)` and `!= ANY(a)` are refused (0A000)** - they need
  left-operand capture, which the token-local rewrite deliberately
  avoids. `!= ALL(a)` -> `NOT IN (...)` works.
- **Subscripts**: integer literals only, 1-based -> 0-based JSON path;
  chained `a[1][2]` supported; qualified `t.a[1]` supported; subscript
  < 1 emits NULL (out of range with lower bound 1); slices and
  expression subscripts refused (0A000). An `AS`-preceded word is
  never treated as a subscript base (CAST protection).
- **`unnest(a)`** rewrites only in FROM position (after FROM/JOIN or a
  comma inside the FROM clause, tracked with paren depth); elsewhere
  refused with a message pointing at the `value` column.
- **`ARRAY[...]` literals**: literal elements only (numbers, strings,
  NULL, TRUE/FALSE, leading `-`); emits PG literal text (not JSON), so
  SELECT display looks right and inserts store the literal form, which
  `arr_json` normalizes downstream. Nested ARRAY and expression
  elements refused.
- **`@>` / `<@` / `&&`**: left operand must be a (possibly qualified)
  column reference; right operand may be a column, string literal,
  parenthesized expression, or ARRAY literal. Rewritten to
  `pg_arr_contains` / `pg_arr_contained` / `pg_arr_overlap` with both
  sides wrapped in `arr_json`. **`||` is NOT rewritten** - it is
  SQLite's string concat; use `array_cat`.
- **`arr_json(x)`** is the lenient normalizer wrapped around every
  array expression: JSON text passes through, raw PG literals are
  parsed with heuristic element typing (numbers-if-all-numeric; quoted
  numerics in text[] literals are mis-typed - documented). This makes
  JSON operations work regardless of which write path stored the value.
- **Registered functions** (deterministic): `arr_json`,
  `pg_arr_contains`/`pg_arr_contained`/`pg_arr_overlap` (multiset
  semantics, 1/0 results - SQLite has no bool), `array_length`,
  `array_upper`, `array_lower`, `cardinality`, `array_position`
  (1-based, 1-D only), `array_to_string` (2/3 args), `string_to_array`
  (2/3 args; empty substring -> NULL when no null_string given),
  `array_cat`, `array_append`, `array_prepend`, `array_remove`.
  Array-returning functions emit PG literal text with text OID
  (documented wire appearance gap); multidimensional args to
  cat/append/prepend are refused.
- **NULL semantics gaps** (documented, not fixed): min/max ANY/ALL
  rewrites ignore NULLs where PG propagates them; empty-array
  `< ANY` yields NULL rather than false.

## Phase 4 as implemented (deviations from the plan)

Scalar `json` (OID 114) and `jsonb` (OID 3802) landed in
`tests/test_pgwire_json.py` (31 tests). Deviations and decisions:

- **Storage**: JSON text as given, validated on the Bind param path
  (22P02 on invalid JSON). PG's jsonb normalization (key order,
  whitespace, duplicate keys) is NOT implemented — open question 3
  resolved to the simplest option. SQL-literal writes bypass
  validation (lenient read path, uuid-codec precedent).
- **Binary**: jsonb binary = single version byte `1` + UTF-8 JSON text
  (PG's jsonb send/recv shape); bad version byte → 22P03. `json`
  (114) has no binary format in PostgreSQL either, so binary json is
  refused with 0A000 on both param and encode paths. Only 3802 joins
  `_BINARY_COPY_OIDS`. Side fix: 3802 was in pgwire's `_STRING_OIDS`,
  so binary jsonb params previously mis-decoded as plain UTF-8; the
  codec now takes precedence in the registry lookup.
- **`->` / `->>` pass through unchanged** — no rewrite rule needed.
  Verified on our SQLite 3.55 that label shorthand (`doc->'a'`), full
  paths, chaining, 0-based integer indexes, and NULL-on-missing-key
  all match PG jsonb semantics exactly. Result OIDs fall back to value
  inference (text OID) — documented gap.
- **`#>` / `#>>` deferred**: SQLite has no path-argument operator, so
  these fail with a SQLite syntax error (honest failure, no silent
  wrong results).
- **`@>` dispatches on operand shape**: dict+dict → jsonb containment
  (`_jsonb_contains`: recursive key-subset for objects,
  duplicate-insensitive element containment for arrays, scalar
  equality with bool distinct from int); list+list keeps the phase-3
  multiset array semantics. `jsonb_contains(a, b)` is registered as
  the function form. `<@` inherits the dispatch via the existing
  argument swap.
- **`arr_json` JSON-object passthrough**: a `{...}` string that fails
  array-literal parsing but parses as JSON passes through as-is (this
  is what makes `doc @> '{"a":1}'` work through the existing `@>`
  rewrite). Array-literal parse keeps precedence, so `{}` remains the
  empty array (the JSON-empty-object reading of `'{}'` is shadowed —
  documented ambiguity, same precedence as `arrays._normalize`).
- **`json[]` / `jsonb[]` arrays deferred** (plan table said phase 4):
  without element codecs they degrade gracefully — `_json`/`_jsonb`
  are not in `_TYPENAME_OID`, so declared-type OID mapping returns
  None and results fall back to value inference. 199/3807 were not
  added to `_BASE_TYPES`.

## Behavior change for existing databases

Columns declared with an array suffix (`int[]`, `text ARRAY`) are
*currently* mis-mapped to their scalar base type (substring matching).
After this lands they map to array types: results change from scalar
OIDs to array OIDs and values from scalars to literals. Such columns
were broken before (a scalar codec on array data); the change is a
fix, but release notes must call it out.

## Phased plan

| Phase | Scope | Effort | Exit criteria | Status |
|---|---|---|---|---|
| 1 — text arrays | declared-type parsing, JSON storage, text literal codec, param/result encode-decode, OIDs + gates + catalog rows | 2-4 d | `int[]`/`text[]` roundtrip in text format via PGClient; catalog shows array OIDs | **done** (72f797a) |
| 2 — binary arrays | binary framing codec, binary params/results, binary COPY gate | 2-3 d | binary roundtrip tests; DuckDB-style binary clients work | **done** (this slice) |
| 3 — SQL surface | quote-aware rewrite pass, subscripts, ANY/ALL, unnest, literals, operators, registered functions | 4-6 d | operator matrix tests green; unsupported shapes error cleanly | **done** (this slice; see "Phase 3 as implemented" below) |
| 4 — json/jsonb | storage, text + binary (version byte) wire, `->`/`->>`/`@>`, declared types | 2-3 d | jsonb roundtrip + operator tests | **done** (this slice; see "Phase 4 as implemented" below) |
| 5 — polish | COPY text/binary integration tests, catalog breadth (pg_type columns, information_schema), docs update, perf note | 1-2 d | full suite green; docs/pgwire-interface.md updated | design (COPY integration tests landed early with phase 2) |

Total: **11-18 person-days**. Phase 3 is the long tail and the most
likely to grow; phases 1-2 are bounded codec work in the established
pattern.

## Risks and mitigations

1. **Rewriter fragility** — mitigated by the quote-aware scanner
   pattern (precedent: `translate_params`) and by refusing unknown
   shapes loudly. `rewrite_sql` itself stays as-is; the array pass is a
   separate, scanner-based stage.
2. **Double-escaping in COPY text** — explicit roundtrip tests with
   quotes, backslashes, NULLs, and nested arrays in array columns.
3. **Gate/codec skew** — OIDs enter `_WIRE_SAFE_OIDS` /
   `_BINARY_COPY_OIDS` only in the same commit as their codecs
   (precedent: the uuid codec slice).
4. **Semantic drift** (type bracketing, jsonb normalization,
   rectangularity) — documented per-feature; same-type common cases
   exact.
5. **Performance** — `json_extract` per row is slower than native
   columns; expression indexes on JSON paths (phase 5 note) mitigate;
   bulk-load findings (docs/bulk-load.md) apply unchanged.

## Testing strategy

- Unit: array literal parser/encoder against PG-documented examples
  (quoting, escapes, NULLs, bounds prefix, nesting); binary framing
  roundtrip; declared-type normalization table tests.
- Wire: PGClient tests mirroring tests/test_pgwire.py — text and binary
  params/results, COPY text and binary with array columns, catalog OID
  assertions, error cases (malformed literals → 22P02/22P04).
- Oracle option (dev-only, WSL): a real PostgreSQL instance to
  cross-check literal/binary encodings byte-for-byte — optional, the
  PG docs examples may suffice.
- Existing suite stays green; behavior-change note verified against a
  pre-existing database with array-suffixed declarations.

## Open questions (input needed)

1. **Element type set for phase 1** — proposal: the wire-safe scalars
   + uuid (table above). Numeric/date/timestamp arrays wait for their
   scalar codecs. OK?
2. **Array slices** (`arr[1:3]`) — include in phase 3 or defer?
3. **jsonb normalization** — RESOLVED (phase 4): store as-given,
   validated on the Bind param path. PG's normalization (key order,
   whitespace, duplicate keys) is NOT implemented — documented gap.
4. **Composite types** — confirm out of scope entirely, or a later
   slice mapping ROW types to JSON objects (the same storage trick)?
5. **Oracle** — spend effort standing up a dev-only real PostgreSQL in
   WSL for byte-level cross-checks, or rely on doc examples + pymongo-
   style client tests?
