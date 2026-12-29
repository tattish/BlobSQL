"""MongoDB wire protocol frontend (phases 0-3: handshake, CRUD, query depth, aggregation).

Speaks OP_MSG (2013) plus the legacy OP_QUERY (2004) initial handshake
that current drivers still use for the first `hello`/`isMaster` on
`admin.$cmd`. Phase 0 commands: hello (isMaster alias), buildInfo,
ping, endSessions. Phase 1: insert, find, update, delete, getMore,
killCursors, listDatabases, listCollections. Phase 2: $regex,
$elemMatch/$all/$size, subdocument/array equality, dotted projections,
update operators ($inc/$push/$pull/$addToSet with $each), multi-update,
upsert, and the create command (collection creation -> SQLite CREATE
TABLE in the same namespace). Phase 3: the aggregate command
(pipeline stages run in Python over read-path documents, serve/
aggregate.py; leading $match stages pushed down as a SQL pre-filter).
Phase 4: count, distinct, createIndexes/listIndexes/dropIndexes
(SQLite expression indexes on json_extract paths), findAndModify,
drop, dropDatabase. See docs/mongodb-commands.md for the full
supported/not-supported command reference. Everything else answers
CommandNotFound (59) cleanly. Trust auth only
for now (decision:
functionality first); non-trust backends are refused with
Unauthorized (13).

The hello response deliberately omits logicalSessionTimeoutMinutes
(no driver sessions), setName/hosts (no replica set), msg (no
sharding) and compression (no OP_COMPRESSED), so drivers treat the
server as a plain standalone. Wire versions are module constants -
settled by the phase-0 spike (pymongo 4.20.3 requires max >= 9; we
advertise 8..13).

Storage routing: the `$db` field of each command maps to
Backend.resolve($db) - the same routing pgwire uses; a collection is
the SQLite table `(_id BLOB PRIMARY KEY, doc TEXT)` in that database
(shared namespace decision: one store, three dialects), created
implicitly on first insert like MongoDB creates collections. Reads run
on the Reader snapshot path (no lease); writes run in one autocommit
write session per command - lease held, one manifest CAS per commit,
or one WAL entry in WAL mode - batched exactly like COPY. MQL -> SQL
translation lives in serve/mql.py.
"""

from __future__ import annotations

import datetime as _dt
import re
import socket
import sqlite3
import struct
import threading

from ..manifest import ManifestError
from ..reader import Reader
from ..writer import WriteSession
from . import Backend, ConnectionState, UnknownDatabase
from .bson import (BsonError, ObjectId, decode_document, encode_document)
from .mql import (MqlError, _MISSING, _get_path, _path_parts, _path_sql,
                  apply_projection, apply_update, dumps_document,
                  id_column_value, key_from_path, loads_document,
                  translate_filter, translate_sort, upsert_base)
from .aggregate import _freeze, run_pipeline, validate_pipeline

# -- op codes ------------------------------------------------------------------------

OP_REPLY = 1
OP_QUERY = 2004
OP_MSG = 2013
OP_COMPRESSED = 2012

_MAX_MESSAGE_SIZE = 48000000

# Wire version range advertised in hello. Settled by the phase-0 spike
# (pymongo 4.20.3, WSL): the driver refuses maxWireVersion < 9
# (MongoDB 4.4); connect+ping validated at 8..9 through 8..25. We
# advertise 8..13 (MongoDB 4.2-5.0): above the current-driver minimum,
# well below the newest wire versions, so drivers enable the least
# extra command surface. Sessions/retryable writes stay off because
# logicalSessionTimeoutMinutes is never advertised.
MIN_WIRE_VERSION = 8
MAX_WIRE_VERSION = 13

# Error codes (MongoDB conventions)
ERR_INTERNAL = 1
ERR_BAD_VALUE = 2
ERR_UNAUTHORIZED = 13
ERR_NAMESPACE_NOT_FOUND = 26
ERR_INDEX_NOT_FOUND = 27
ERR_COMMAND_NOT_FOUND = 59
ERR_CURSOR_NOT_FOUND = 43
ERR_NAMESPACE_EXISTS = 48
ERR_DUPLICATE_KEY = 11000

_ERROR_NAMES = {
    ERR_INTERNAL: "InternalError",
    ERR_BAD_VALUE: "BadValue",
    ERR_UNAUTHORIZED: "Unauthorized",
    ERR_NAMESPACE_NOT_FOUND: "NamespaceNotFound",
    ERR_INDEX_NOT_FOUND: "IndexNotFound",
    ERR_COMMAND_NOT_FOUND: "CommandNotFound",
    ERR_CURSOR_NOT_FOUND: "CursorNotFound",
    ERR_NAMESPACE_EXISTS: "NamespaceExists",
    ERR_DUPLICATE_KEY: "DuplicateKey",
}

_flag_bits_more_to_come = 1 << 1
_flag_bits_checksum = 1 << 0

_connection_counter = threading.Lock()
_connection_next = [1]


def _next_connection_id() -> int:
    with _connection_counter:
        cid = _connection_next[0]
        _connection_next[0] += 1
        return cid


def _error_doc(code: int, errmsg: str) -> dict:
    return {"ok": 0.0, "errmsg": errmsg, "code": code,
            "codeName": _ERROR_NAMES.get(code, "UnknownError")}


class MongoError(Exception):
    """A command-level error with a MongoDB code; mapped to an error doc."""

    def __init__(self, code: int, errmsg: str):
        super().__init__(errmsg)
        self.code = code
        self.errmsg = errmsg


def _quote_coll(name: str) -> str:
    """Quote a collection name as a SQLite identifier. MongoDB allows
    dots, $ and spaces in collection names, so this accepts anything
    without a null byte (unlike the pgwire ident quoting)."""
    if not name or "\x00" in name:
        raise MongoError(ERR_BAD_VALUE, f"invalid collection name {name!r}")
    return '"' + name.replace('"', '""') + '"'


_INDEX_SQL_RE = re.compile(
    r'^\s*CREATE\s+(UNIQUE\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?'
    r'"((?:[^"]|"")+)"\s+ON\s+"(?:[^"]|"")+"\s*\((.*)\)\s*$',
    re.IGNORECASE | re.DOTALL)
_INDEX_TERM_RE = re.compile(
    r"json_extract\(\s*doc\s*,\s*'((?:[^']|'')+)'\s*\)"
    r"(?:\s+(ASC|DESC))?", re.IGNORECASE)


def _parse_index_sql(name: str, sql: str):
    """Parse back an index definition generated by _cmd_createindexes.
    Returns a listIndexes spec, or None for indexes not created through
    the mongodb frontend (unparseable SQL is skipped by listIndexes -
    documented gap)."""
    m = _INDEX_SQL_RE.match(sql or "")
    if not m:
        return None
    unique_s, quoted_name, terms_sql = m.groups()
    if quoted_name.replace('""', '"') != name:
        return None
    key = {}
    pos = 0
    for tm in _INDEX_TERM_RE.finditer(terms_sql):
        if terms_sql[pos:tm.start()].strip() not in ("", ","):
            return None
        pos = tm.end()
        path = tm.group(1).replace("''", "'")
        try:
            field = key_from_path(path)
        except MqlError:
            return None
        key[field] = -1 if (tm.group(2) or "ASC").upper() == "DESC" else 1
    if not key or terms_sql[pos:].strip():
        return None
    spec = {"v": 2, "key": key, "name": name}
    if unique_s:
        spec["unique"] = True
    return spec


def _regexp_impl(pattern, value):
    """SQLite regexp(pattern, value) for $regex. Patterns are validated
    at translation time; non-string fields never match (MongoDB semantics).
    Python re is close to PCRE for common patterns (documented gap)."""
    if not isinstance(value, str):
        return 0
    try:
        return 1 if re.search(pattern, value) else 0
    except re.error:
        return 0


class MongoHandler:
    """MongoDB wire protocol connection handler (phases 0-1).

    Instantiated per connection as ``MongoHandler(sock, backend)``;
    ``run()`` serves until the client disconnects.
    """

    def __init__(self, sock: socket.socket, backend: Backend):
        self.sock = sock
        self.backend = backend
        self.connection_id = _next_connection_id()
        self._request_id = 0
        self._states: dict[str, ConnectionState] = {}  # $db -> state
        self.cursors: dict[int, dict] = {}             # cursor id -> entry
        self._cursor_counter = 0

    # -- framing ---------------------------------------------------------------

    def _read_exactly(self, n: int) -> bytes:
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise EOFError
            buf += chunk
        return buf

    def _send_message(self, response_to: int, op_code: int,
                      body: bytes) -> None:
        self._request_id += 1
        header = struct.pack("<iiii", 16 + len(body), self._request_id,
                             response_to, op_code)
        self.sock.sendall(header + body)

    # -- lifecycle ---------------------------------------------------------------

    def run(self) -> None:
        try:
            self._message_loop()
        except (EOFError, ConnectionResetError, BrokenPipeError, OSError):
            return  # client went away
        finally:
            for cid in list(self.cursors):
                self._close_cursor(cid)

    def _message_loop(self) -> None:
        while True:
            header = self._read_exactly(16)
            length, request_id, _response_to, op_code = struct.unpack(
                "<iiii", header)
            if length < 16 or length > _MAX_MESSAGE_SIZE:
                raise EOFError  # framing violation: drop the connection
            body = self._read_exactly(length - 16)
            if op_code == OP_QUERY:
                self._handle_op_query(request_id, body)
            elif op_code == OP_MSG:
                self._handle_op_msg(request_id, body)
            elif op_code == OP_COMPRESSED:
                # Never advertised; a client sending it anyway gets a
                # clean error on the uncompressed channel is impossible
                # (we cannot decode it) - drop.
                raise EOFError
            else:
                raise EOFError  # unknown op code: drop

    # -- OP_QUERY (legacy initial handshake) ---------------------------------------

    def _handle_op_query(self, request_id: int, body: bytes) -> None:
        # int32 flags, cstring fullCollectionName, int32 numberToSkip,
        # int32 numberToReturn, query document, [returnFieldsSelector]
        try:
            pos = 4
            end = body.index(b"\x00", pos)
            collection = body[pos:end].decode("utf-8", "replace")
            pos = end + 1 + 8  # skip numberToSkip + numberToReturn
            query, _ = decode_document(body[pos:])
        except (ValueError, BsonError) as e:
            self._send_op_reply(request_id, _error_doc(ERR_BAD_VALUE,
                                                       f"bad OP_QUERY: {e}"))
            return
        cmd = next(iter(query), "")
        if collection.endswith("$cmd") and cmd in ("hello", "isMaster",
                                                   "ismaster"):
            self._send_op_reply(request_id, self._hello_doc())
        else:
            self._send_op_reply(request_id, _error_doc(
                ERR_COMMAND_NOT_FOUND,
                f"no such command: {cmd or collection!r}"))

    def _send_op_reply(self, response_to: int, doc: dict) -> None:
        # int32 responseFlags, int64 cursorID, int32 startingFrom,
        # int32 numberReturned, documents
        body = struct.pack("<iqii", 0, 0, 0, 1) + encode_document(doc)
        self._send_message(response_to, OP_REPLY, body)

    # -- OP_MSG ----------------------------------------------------------------------

    def _handle_op_msg(self, request_id: int, body: bytes) -> None:
        (flag_bits,) = struct.unpack_from("<i", body, 0)
        pos = 4
        if flag_bits & _flag_bits_checksum:
            body = body[:-4]  # strip the CRC-32C checksum; never verify
        command_doc = None
        sequences: dict[str, list] = {}
        try:
            while pos < len(body):
                kind = body[pos]
                pos += 1
                if kind == 0:
                    command_doc, consumed = decode_document(body[pos:])
                    pos += consumed
                elif kind == 1:
                    (size,) = struct.unpack_from("<i", body, pos)
                    end = pos + size
                    pos += 4
                    z = body.index(b"\x00", pos)
                    identifier = body[pos:z].decode("utf-8", "replace")
                    pos = z + 1
                    docs = []
                    while pos < end:
                        doc, consumed = decode_document(body[pos:end])
                        docs.append(doc)
                        pos += consumed
                    pos = end
                    sequences[identifier] = docs
                else:
                    self._send_msg_response(request_id, _error_doc(
                        ERR_BAD_VALUE, f"unknown section kind {kind}"))
                    return
        except (ValueError, BsonError, struct.error) as e:
            self._send_msg_response(request_id, _error_doc(
                ERR_BAD_VALUE, f"malformed OP_MSG: {e}"))
            return
        if command_doc is None:
            self._send_msg_response(request_id, _error_doc(
                ERR_BAD_VALUE, "OP_MSG without a body section"))
            return
        response = self._dispatch(command_doc, sequences)
        if not (flag_bits & _flag_bits_more_to_come):
            self._send_msg_response(request_id, response)

    def _send_msg_response(self, response_to: int, doc: dict) -> None:
        body = struct.pack("<i", 0) + b"\x00" + encode_document(doc)
        self._send_message(response_to, OP_MSG, body)

    # -- commands ----------------------------------------------------------------------

    def _dispatch(self, doc: dict, sequences: dict[str, list]) -> dict:
        cmd = next(iter(doc), "")
        if self.backend.auth != "trust":
            return _error_doc(ERR_UNAUTHORIZED,
                              "mongodb frontend: authentication is not "
                              "implemented yet (serve with --auth trust)")
        try:
            return self._run_command(cmd, doc, sequences)
        except MongoError as e:
            return _error_doc(e.code, e.errmsg)
        except MqlError as e:
            return _error_doc(ERR_BAD_VALUE, str(e))
        except sqlite3.IntegrityError as e:
            return _error_doc(ERR_DUPLICATE_KEY, f"duplicate key error: {e}")
        except BsonError as e:
            return _error_doc(ERR_BAD_VALUE, f"bad BSON: {e}")
        except Exception as e:
            # Never drop the connection on a command error: map unexpected
            # failures (e.g. sqlite OperationalError) to InternalError.
            return _error_doc(ERR_INTERNAL, f"{type(e).__name__}: {e}")

    def _run_command(self, cmd: str, doc: dict,
                     sequences: dict[str, list]) -> dict:
        if cmd in ("hello", "isMaster", "ismaster"):
            return self._hello_doc()
        if cmd == "buildInfo":
            return {"ok": 1.0, "version": "7.0.0-blobsql",
                    "gitVersion": "blobsql", "modules": [],
                    "sysInfo": "deprecated", "versionArray": [7, 0, 0, 0],
                    "bits": 64, "debug": False,
                    "maxBsonObjectSize": 16777216,
                    "buildEnvironment": {}}
        if cmd == "ping":
            return {"ok": 1.0}
        if cmd == "endSessions":
            return {"ok": 1.0}
        if cmd == "insert":
            return self._cmd_insert(doc, sequences)
        if cmd == "find":
            return self._cmd_find(doc)
        if cmd == "update":
            return self._cmd_update(doc, sequences)
        if cmd == "delete":
            return self._cmd_delete(doc, sequences)
        if cmd == "getMore":
            return self._cmd_getmore(doc)
        if cmd == "killCursors":
            return self._cmd_killcursors(doc)
        if cmd == "listDatabases":
            return self._cmd_listdatabases()
        if cmd == "listCollections":
            return self._cmd_listcollections(doc)
        if cmd == "create":
            return self._cmd_create(doc)
        if cmd == "aggregate":
            return self._cmd_aggregate(doc)
        if cmd == "count":
            return self._cmd_count(doc)
        if cmd == "distinct":
            return self._cmd_distinct(doc)
        if cmd == "createIndexes":
            return self._cmd_createindexes(doc)
        if cmd == "listIndexes":
            return self._cmd_listindexes(doc)
        if cmd == "dropIndexes":
            return self._cmd_dropindexes(doc)
        if cmd == "findAndModify":
            return self._cmd_findandmodify(doc)
        if cmd == "drop":
            return self._cmd_drop(doc)
        if cmd == "dropDatabase":
            return self._cmd_dropdatabase(doc)
        raise MongoError(ERR_COMMAND_NOT_FOUND, f"no such command: {cmd}")

    # -- engine access (read path / write path, same batching as COPY) ----------

    def _state_for(self, db_name: str) -> ConnectionState:
        state = self._states.get(db_name)
        if state is None:
            try:
                resolved = self.backend.resolve(db_name)
            except UnknownDatabase:
                raise MongoError(ERR_NAMESPACE_NOT_FOUND,
                                 f"database {db_name!r} does not exist")
            state = ConnectionState(self.backend, resolved, "")
            self._states[db_name] = state
        return state

    def _read_conn(self, state: ConnectionState) -> sqlite3.Connection:
        reader = Reader(state.container, state.db_name,
                        self.backend._snapdir(state))
        return self._prepare_conn(reader.connect())

    @staticmethod
    def _prepare_conn(conn: sqlite3.Connection) -> sqlite3.Connection:
        conn.create_function("regexp", 2, _regexp_impl)
        return conn

    def _write(self, state: ConnectionState, run):
        """Run run(conn) in one autocommit write session: lease held, one
        manifest CAS per commit (or one WAL entry in WAL mode) - the same
        batching COPY uses. run must be re-runnable (WAL retries)."""
        def prepared(conn):
            return run(self._prepare_conn(conn))

        if self.backend.wal:
            return self.backend._wal_write(state, prepared)
        with WriteSession(state.container, state.db_name,
                          owner=state.user or None,
                          consistency=self.backend._consistency_for(state),
                          lease_wait=self.backend.lease_wait) as session:
            conn = session.connect()
            try:
                result = prepared(conn)
                conn.commit()
            finally:
                conn.close()
            session.commit()
            return result

    def _collection_exists(self, state: ConnectionState,
                           coll: str) -> bool:
        conn = self._read_conn(state)
        try:
            return conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (coll,)).fetchone() is not None
        finally:
            conn.close()

    # -- cursors ---------------------------------------------------------------------

    def _new_cursor_id(self) -> int:
        self._cursor_counter += 1
        return (self.connection_id << 32) | self._cursor_counter

    def _close_cursor(self, cid: int) -> None:
        entry = self.cursors.pop(cid, None)
        if entry is not None:
            conn = entry.get("conn")
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

    # -- phase 1 commands --------------------------------------------------------------

    def _cmd_insert(self, doc: dict, sequences: dict[str, list]) -> dict:
        db = doc.get("$db", "admin")
        coll = doc.get("insert")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE, "insert requires a collection name")
        docs = sequences.get("documents") or doc.get("documents") or []
        if not isinstance(docs, list):
            raise MongoError(ERR_BAD_VALUE, "documents must be an array")
        state = self._state_for(db)
        table = _quote_coll(coll)
        rows = []
        for d in docs:
            if not isinstance(d, dict):
                raise MongoError(ERR_BAD_VALUE,
                                 "insert documents must be objects")
            d = dict(d)
            if "_id" not in d:
                d["_id"] = ObjectId.generate()
            rows.append((id_column_value(d["_id"]), dumps_document(d)))

        def run(conn):
            conn.execute(f"CREATE TABLE IF NOT EXISTS {table} "
                         f"(_id BLOB PRIMARY KEY, doc TEXT)")
            conn.executemany(f"INSERT INTO {table} (_id, doc) "
                             f"VALUES (?, ?)", rows)
            return len(rows)

        n = self._write(state, run) if rows else 0
        return {"ok": 1.0, "n": n}

    def _cmd_find(self, doc: dict) -> dict:
        db = doc.get("$db", "admin")
        coll = doc.get("find")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE, "find requires a collection name")
        if doc.get("collation") not in (None, {}, {"locale": "simple"}):
            raise MongoError(ERR_BAD_VALUE,
                             "collation is not supported")
        state = self._state_for(db)
        ns = f"{db}.{coll}"
        if not self._collection_exists(state, coll):
            return {"cursor": {"id": 0, "ns": ns, "firstBatch": []},
                    "ok": 1.0}
        where, params = translate_filter(doc.get("filter"))
        order = translate_sort(doc.get("sort"))
        projection = doc.get("projection")
        limit = doc.get("limit") or 0
        skip = doc.get("skip") or 0
        single = bool(doc.get("singleBatch"))
        if not isinstance(limit, int) or not isinstance(skip, int):
            raise MongoError(ERR_BAD_VALUE, "limit/skip must be integers")
        if limit < 0:
            single, limit = True, -limit
        batch = doc.get("batchSize") or 101
        if not isinstance(batch, int) or batch <= 0:
            raise MongoError(ERR_BAD_VALUE, "batchSize must be a positive int")
        sql = f"SELECT doc FROM {_quote_coll(coll)} WHERE {where}"
        if order:
            sql += f" ORDER BY {order}"
        if limit:
            sql += f" LIMIT {limit}"
        if skip:
            # SQLite requires LIMIT before OFFSET; -1 means no limit
            sql += f" OFFSET {skip}" if limit else f" LIMIT -1 OFFSET {skip}"
        conn = self._read_conn(state)
        try:
            cur = conn.execute(sql, params)
            rows = cur.fetchall() if single else cur.fetchmany(batch)
        except Exception:
            conn.close()
            raise
        docs = [apply_projection(loads_document(r[0]), projection)
                for r in rows]
        if single or len(rows) < batch:
            conn.close()
            cid = 0
        else:
            cid = self._new_cursor_id()
            self.cursors[cid] = {"conn": conn, "cur": cur, "ns": ns,
                                 "batch": batch, "projection": projection}
        return {"cursor": {"id": cid, "ns": ns, "firstBatch": docs},
                "ok": 1.0}

    def _cmd_getmore(self, doc: dict) -> dict:
        cid = doc.get("getMore")
        entry = self.cursors.get(cid)
        if entry is None:
            raise MongoError(ERR_CURSOR_NOT_FOUND,
                            f"cursor {cid} not found")
        batch = doc.get("batchSize") or entry["batch"]
        if not isinstance(batch, int) or batch <= 0:
            raise MongoError(ERR_BAD_VALUE,
                             "batchSize must be a positive int")
        if "docs" in entry:
            # aggregation cursor: pre-computed result list
            nxt = entry["docs"][entry["pos"]:entry["pos"] + batch]
            entry["pos"] += len(nxt)
            if entry["pos"] >= len(entry["docs"]):
                self._close_cursor(cid)
                cid = 0
            return {"cursor": {"id": cid, "ns": entry["ns"],
                               "nextBatch": nxt}, "ok": 1.0}
        try:
            rows = entry["cur"].fetchmany(batch)
        except Exception:
            self._close_cursor(cid)
            raise
        docs = [apply_projection(loads_document(r[0]), entry["projection"])
                for r in rows]
        if len(rows) < batch:
            self._close_cursor(cid)
            cid = 0
        return {"cursor": {"id": cid, "ns": entry["ns"], "nextBatch": docs},
                "ok": 1.0}

    def _cmd_killcursors(self, doc: dict) -> dict:
        ids = doc.get("cursors") or []
        killed, notfound = [], []
        for cid in ids:
            if cid in self.cursors:
                self._close_cursor(cid)
                killed.append(cid)
            else:
                notfound.append(cid)
        return {"ok": 1.0, "cursorsKilled": killed,
                "cursorsNotFound": notfound, "cursorsAlive": [],
                "cursorsUnknown": []}

    def _cmd_update(self, doc: dict, sequences: dict[str, list]) -> dict:
        db = doc.get("$db", "admin")
        coll = doc.get("update")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE, "update requires a collection name")
        updates = sequences.get("updates") or doc.get("updates") or []
        if not isinstance(updates, list):
            raise MongoError(ERR_BAD_VALUE, "updates must be an array")
        state = self._state_for(db)
        # Validate every update spec upfront (MongoDB validates even when
        # nothing matches); apply_update on an empty doc is a dry run.
        for u in updates:
            if not isinstance(u, dict):
                raise MongoError(ERR_BAD_VALUE,
                                 "update entries must be objects")
            if "u" not in u:
                raise MongoError(ERR_BAD_VALUE,
                                 "update entry requires a 'u' document")
            try:
                apply_update({}, u["u"])
            except MqlError as e:
                raise MongoError(ERR_BAD_VALUE, str(e))
        if not updates or not self._collection_exists(state, coll):
            if updates and any(u.get("upsert") for u in updates):
                pass  # upsert into a missing collection creates it below
            else:
                return {"ok": 1.0, "n": 0, "nModified": 0}
        table = _quote_coll(coll)

        def run(conn):
            # Fresh counts per call: WAL retries re-run the whole unit.
            result = {"n": 0, "nModified": 0, "upserted": []}
            conn.execute(f"CREATE TABLE IF NOT EXISTS {table} "
                         f"(_id BLOB PRIMARY KEY, doc TEXT)")
            for index, u in enumerate(updates):
                q = u.get("q") or {}
                uu = u.get("u")
                multi = bool(u.get("multi"))
                upsert = bool(u.get("upsert"))
                where, params = translate_filter(q)
                sql = f"SELECT _id, doc FROM {table} WHERE {where}"
                if not multi:
                    sql += " LIMIT 1"
                rows = conn.execute(sql, params).fetchall()
                if not rows:
                    if not upsert:
                        continue
                    # upsert: base doc from the query's equality fields,
                    # then apply the update spec to it
                    base = upsert_base(q)
                    if "_id" not in base:
                        base["_id"] = ObjectId.generate()
                    newdoc = apply_update(base, uu)
                    if "_id" not in newdoc:
                        newdoc["_id"] = base["_id"]
                    conn.execute(f"INSERT INTO {table} (_id, doc) "
                                 f"VALUES (?, ?)",
                                 (id_column_value(newdoc["_id"]),
                                  dumps_document(newdoc)))
                    result["n"] += 1
                    result["upserted"].append(
                        {"index": index, "_id": newdoc["_id"]})
                    continue
                for _id, doctext in rows:
                    newdoc = apply_update(loads_document(doctext), uu)
                    conn.execute(f"UPDATE {table} SET doc = ? "
                                 f"WHERE _id = ?",
                                 (dumps_document(newdoc), _id))
                    result["n"] += 1
                    result["nModified"] += 1
            return result

        result = self._write(state, run)
        # n == nModified: we rewrite every matched doc (documented gap;
        # SQLite rowcount cannot distinguish matched from modified).
        response = {"ok": 1.0, "n": result["n"],
                    "nModified": result["nModified"]}
        if result["upserted"]:
            response["upserted"] = result["upserted"]
        return response

    def _cmd_aggregate(self, doc: dict) -> dict:
        """aggregate command: pipeline stages run in Python over docs
        fetched through the read path (serve/aggregate.py); leading
        $match stages are additionally pushed down as a SQL WHERE
        pre-filter. Results batch out through the cursor mechanism."""
        db = doc.get("$db", "admin")
        coll = doc.get("aggregate")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE,
                             "aggregate requires a collection name")
        pipeline = doc.get("pipeline") or []
        try:
            validate_pipeline(pipeline)
        except MqlError as e:
            raise MongoError(ERR_BAD_VALUE, str(e))
        batch = doc.get("batchSize") or 101
        if not isinstance(batch, int) or isinstance(batch, bool) \
                or batch <= 0:
            raise MongoError(ERR_BAD_VALUE,
                             "batchSize must be a positive int")
        state = self._state_for(db)
        ns = f"{db}.{coll}"
        # Leading $match stages: SQL pre-filter (the stages still run in
        # Python for exact semantics; the SQL side only narrows the fetch).
        leading = []
        for stage in pipeline:
            if isinstance(stage, dict) and set(stage) == {"$match"} \
                    and isinstance(stage["$match"], dict):
                leading.append(stage["$match"])
            else:
                break
        if self._collection_exists(state, coll):
            if leading:
                flt = leading[0] if len(leading) == 1 \
                    else {"$and": leading}
                where, params = translate_filter(flt)
            else:
                where, params = "1=1", []
            conn = self._read_conn(state)
            try:
                rows = conn.execute(
                    f"SELECT doc FROM {_quote_coll(coll)} WHERE {where}",
                    params).fetchall()
            finally:
                conn.close()
            docs = [loads_document(r[0]) for r in rows]
        else:
            docs = []
        try:
            result = run_pipeline(docs, pipeline)
        except MqlError as e:
            raise MongoError(ERR_BAD_VALUE, str(e))
        first = result[:batch]
        if len(result) <= batch:
            cid = 0
        else:
            cid = self._new_cursor_id()
            self.cursors[cid] = {"docs": result, "pos": len(first),
                                 "ns": ns, "batch": batch}
        return {"cursor": {"id": cid, "ns": ns, "firstBatch": first},
                "ok": 1.0}

    def _cmd_create(self, doc: dict) -> dict:
        """create command -> SQLite CREATE TABLE in the same namespace
        (shared-namespace decision: the collection is immediately
        visible to pgwire/SQLite as the table (_id, doc))."""
        db = doc.get("$db", "admin")
        coll = doc.get("create")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE, "create requires a collection name")
        for opt in ("capped", "size", "max", "timeseries", "clusteredIndex",
                    "expireAfterSeconds"):
            if doc.get(opt):
                raise MongoError(ERR_BAD_VALUE,
                                 f"create option {opt!r} is not supported")
        state = self._state_for(db)
        if self._collection_exists(state, coll):
            raise MongoError(ERR_NAMESPACE_EXISTS,
                             f"collection already exists: {coll}")
        table = _quote_coll(coll)

        def run(conn):
            conn.execute(f"CREATE TABLE {table} "
                         f"(_id BLOB PRIMARY KEY, doc TEXT)")

        self._write(state, run)
        return {"ok": 1.0}

    def _cmd_delete(self, doc: dict, sequences: dict[str, list]) -> dict:
        db = doc.get("$db", "admin")
        coll = doc.get("delete")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE, "delete requires a collection name")
        deletes = sequences.get("deletes") or doc.get("deletes") or []
        if not isinstance(deletes, list):
            raise MongoError(ERR_BAD_VALUE, "deletes must be an array")
        state = self._state_for(db)
        if not deletes or not self._collection_exists(state, coll):
            return {"ok": 1.0, "n": 0}
        table = _quote_coll(coll)
        count = [0]

        def run(conn):
            for d in deletes:
                if not isinstance(d, dict):
                    raise MongoError(ERR_BAD_VALUE,
                                     "delete entries must be objects")
                where, params = translate_filter(d.get("q"))
                if d.get("limit") == 1:
                    sql = (f"DELETE FROM {table} WHERE _id IN "
                           f"(SELECT _id FROM {table} WHERE {where} LIMIT 1)")
                else:
                    sql = f"DELETE FROM {table} WHERE {where}"
                cur = conn.execute(sql, params)
                count[0] += max(cur.rowcount, 0)
            return count[0]

        self._write(state, run)
        return {"ok": 1.0, "n": count[0]}

    def _cmd_listdatabases(self) -> dict:
        names = self.backend.list_databases()
        return {"ok": 1.0,
                "databases": [{"name": n, "empty": False} for n in names]}

    def _cmd_listcollections(self, doc: dict) -> dict:
        db = doc.get("$db", "admin")
        state = self._state_for(db)
        conn = self._read_conn(state)
        try:
            rows = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name").fetchall()
        finally:
            conn.close()
        batch = [{"name": r[0], "type": "collection"} for r in rows]
        return {"cursor": {"id": 0, "ns": f"{db}.$cmd.listCollections",
                           "firstBatch": batch}, "ok": 1.0}

    # -- phase 4: indexes, count/distinct, findAndModify, drop -------------------

    def _index_specs(self, state: ConnectionState, coll: str) -> list:
        """listIndexes specs: the synthesized _id_ spec first, then every
        index whose sqlite_master SQL parses back as one of ours."""
        specs = [{"v": 2, "key": {"_id": 1}, "name": "_id_"}]
        conn = self._read_conn(state)
        try:
            rows = conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='index' "
                "AND tbl_name=? AND sql IS NOT NULL", (coll,)).fetchall()
        finally:
            conn.close()
        for name, sql in rows:
            spec = _parse_index_sql(name, sql)
            if spec is not None:
                specs.append(spec)
        return specs

    def _cmd_count(self, doc: dict) -> dict:
        db = doc.get("$db", "admin")
        coll = doc.get("count")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE, "count requires a collection name")
        skip = doc.get("skip") or 0
        limit = doc.get("limit") or 0
        for label, v in (("skip", skip), ("limit", limit)):
            if not isinstance(v, int) or isinstance(v, bool) or v < 0:
                raise MongoError(ERR_BAD_VALUE,
                                 f"{label} must be a non-negative integer")
        state = self._state_for(db)
        if not self._collection_exists(state, coll):
            return {"ok": 1.0, "n": 0}
        where, params = translate_filter(doc.get("query") or {})
        sub = f"SELECT 1 FROM {_quote_coll(coll)} WHERE {where}"
        if limit:
            sub += f" LIMIT {limit}"
        if skip:
            sub += f" OFFSET {skip}" if limit else f" LIMIT -1 OFFSET {skip}"
        conn = self._read_conn(state)
        try:
            n = conn.execute(f"SELECT COUNT(*) FROM ({sub})",
                             params).fetchone()[0]
        finally:
            conn.close()
        return {"ok": 1.0, "n": n}

    def _cmd_distinct(self, doc: dict) -> dict:
        """distinct: values extracted Python-side (json_extract cannot
        distinguish wrapper objects from plain JSON text); the query
        filter is pushed down as a SQL WHERE pre-filter. Array field
        values contribute their elements, like MongoDB."""
        db = doc.get("$db", "admin")
        coll = doc.get("distinct")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE,
                             "distinct requires a collection name")
        key = doc.get("key")
        if not isinstance(key, str) or not key:
            raise MongoError(ERR_BAD_VALUE, "distinct requires a key")
        state = self._state_for(db)
        if not self._collection_exists(state, coll):
            return {"ok": 1.0, "values": []}
        where, params = translate_filter(doc.get("query") or {})
        conn = self._read_conn(state)
        try:
            rows = conn.execute(
                f"SELECT doc FROM {_quote_coll(coll)} WHERE {where}",
                params).fetchall()
        finally:
            conn.close()
        parts = _path_parts(key)
        seen = set()
        values = []
        for (doctext,) in rows:
            v = _get_path(loads_document(doctext), parts)
            if v is _MISSING:
                continue
            for item in (v if isinstance(v, list) else [v]):
                frozen = _freeze(item)
                if frozen not in seen:
                    seen.add(frozen)
                    values.append(item)
        return {"ok": 1.0, "values": values}

    def _cmd_createindexes(self, doc: dict) -> dict:
        """createIndexes -> SQLite expression indexes on json_extract
        paths, in the same namespace (visible to SQLite/pgwire too).
        Same-name indexes are a no-op (IF NOT EXISTS); the _id key is
        served by the PRIMARY KEY and skipped."""
        db = doc.get("$db", "admin")
        coll = doc.get("createIndexes")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE,
                             "createIndexes requires a collection name")
        indexes = doc.get("indexes")
        if not isinstance(indexes, list) or not indexes:
            raise MongoError(ERR_BAD_VALUE,
                             "createIndexes requires an indexes array")
        state = self._state_for(db)
        table = _quote_coll(coll)
        statements = []
        for spec in indexes:
            if not isinstance(spec, dict):
                raise MongoError(ERR_BAD_VALUE, "index specs must be objects")
            key = spec.get("key")
            if not isinstance(key, dict) or not key:
                raise MongoError(ERR_BAD_VALUE,
                                 "index spec requires a key object")
            for opt in ("sparse", "expireAfterSeconds",
                        "partialFilterExpression", "collation",
                        "wildcardProjection", "hidden", "storageEngine"):
                if spec.get(opt) not in (None, False):
                    raise MongoError(ERR_BAD_VALUE,
                                     f"index option {opt!r} is not supported")
            name = spec.get("name")
            if not isinstance(name, str) or not name:
                name = "_".join(f"{k}_{v}" for k, v in key.items())
            terms = []
            for field, direction in key.items():
                if not isinstance(field, str) or direction not in (1, -1):
                    raise MongoError(ERR_BAD_VALUE,
                                     f"bad index key {field!r}: {direction!r}")
                if field == "_id":
                    continue  # the PRIMARY KEY serves as the _id index
                terms.append(f"json_extract(doc, {_path_sql(field)}) "
                             f"{'DESC' if direction == -1 else 'ASC'}")
            if not terms:
                continue  # _id-only spec: nothing to create
            unique = "UNIQUE " if spec.get("unique") else ""
            statements.append(
                f"CREATE {unique}INDEX IF NOT EXISTS {_quote_coll(name)} "
                f"ON {table} ({', '.join(terms)})")
        before = len(self._index_specs(state, coll)) \
            if self._collection_exists(state, coll) else 0

        def run(conn):
            conn.execute(f"CREATE TABLE IF NOT EXISTS {table} "
                         f"(_id BLOB PRIMARY KEY, doc TEXT)")
            for sql in statements:
                conn.execute(sql)

        self._write(state, run)
        after = len(self._index_specs(state, coll))
        return {"ok": 1.0, "numIndexesBefore": before,
                "numIndexesAfter": after}

    def _cmd_listindexes(self, doc: dict) -> dict:
        db = doc.get("$db", "admin")
        coll = doc.get("listIndexes")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE,
                             "listIndexes requires a collection name")
        state = self._state_for(db)
        if not self._collection_exists(state, coll):
            raise MongoError(ERR_NAMESPACE_NOT_FOUND,
                             f"ns not found: {db}.{coll}")
        specs = self._index_specs(state, coll)
        return {"cursor": {"id": 0, "ns": f"{db}.$cmd.listIndexes",
                           "firstBatch": specs}, "ok": 1.0}

    def _cmd_dropindexes(self, doc: dict) -> dict:
        db = doc.get("$db", "admin")
        coll = doc.get("dropIndexes")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE,
                             "dropIndexes requires a collection name")
        index = doc.get("index")
        if not isinstance(index, str) or not index:
            raise MongoError(ERR_BAD_VALUE,
                             "dropIndexes requires an index name or '*'")
        state = self._state_for(db)
        if not self._collection_exists(state, coll):
            raise MongoError(ERR_NAMESPACE_NOT_FOUND,
                             f"ns not found: {db}.{coll}")
        specs = self._index_specs(state, coll)
        if index == "*":
            targets = [s["name"] for s in specs if s["name"] != "_id_"]
        else:
            if index == "_id_":
                raise MongoError(ERR_BAD_VALUE,
                                 "cannot drop the _id index")
            if index not in {s["name"] for s in specs}:
                raise MongoError(ERR_INDEX_NOT_FOUND,
                                 f"index not found: {index}")
            targets = [index]

        def run(conn):
            for name in targets:
                conn.execute(f"DROP INDEX IF EXISTS {_quote_coll(name)}")

        self._write(state, run)
        return {"ok": 1.0}

    def _cmd_findandmodify(self, doc: dict) -> dict:
        """findAndModify: one write session - select the target doc
        (query + sort), then update or remove it, returning the old doc
        (default) or the new one (new: true). Upsert follows the update
        command's base-doc rules."""
        db = doc.get("$db", "admin")
        coll = doc.get("findAndModify")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE,
                             "findAndModify requires a collection name")
        update = doc.get("update")
        remove = bool(doc.get("remove"))
        new = bool(doc.get("new"))
        upsert = bool(doc.get("upsert"))
        fields = doc.get("fields")
        if remove and update is not None:
            raise MongoError(ERR_BAD_VALUE,
                             "findAndModify: remove and update are "
                             "mutually exclusive")
        if not remove and update is None:
            raise MongoError(ERR_BAD_VALUE,
                             "findAndModify requires 'update' or 'remove'")
        if update is not None:
            try:
                apply_update({}, update)  # validate even when nothing matches
            except MqlError as e:
                raise MongoError(ERR_BAD_VALUE, str(e))
        state = self._state_for(db)
        if not upsert and not self._collection_exists(state, coll):
            return {"ok": 1.0, "value": None,
                    "lastErrorObject": {"n": 0, "updatedExisting": False}}
        q = doc.get("query") or {}
        where, params = translate_filter(q)
        order = translate_sort(doc.get("sort"))
        if order:
            order = " ORDER BY " + order
        table = _quote_coll(coll)

        def run(conn):
            conn.execute(f"CREATE TABLE IF NOT EXISTS {table} "
                         f"(_id BLOB PRIMARY KEY, doc TEXT)")
            row = conn.execute(
                f"SELECT _id, doc FROM {table} WHERE {where}{order} "
                f"LIMIT 1", params).fetchone()
            if row is None:
                if not (upsert and update is not None):
                    return {"value": None,
                            "lastErrorObject": {"n": 0,
                                                "updatedExisting": False}}
                base = upsert_base(q)
                if "_id" not in base:
                    base["_id"] = ObjectId.generate()
                newdoc = apply_update(base, update)
                if "_id" not in newdoc:
                    newdoc["_id"] = base["_id"]
                conn.execute(f"INSERT INTO {table} (_id, doc) VALUES (?, ?)",
                             (id_column_value(newdoc["_id"]),
                              dumps_document(newdoc)))
                value = apply_projection(newdoc, fields) if new else None
                return {"value": value,
                        "lastErrorObject": {"n": 1, "updatedExisting": False,
                                            "upserted": newdoc["_id"]}}
            _id, doctext = row
            olddoc = loads_document(doctext)
            if remove:
                conn.execute(f"DELETE FROM {table} WHERE _id = ?", (_id,))
                return {"value": apply_projection(olddoc, fields),
                        "lastErrorObject": {"n": 1, "updatedExisting": True}}
            newdoc = apply_update(olddoc, update)
            conn.execute(f"UPDATE {table} SET doc = ? WHERE _id = ?",
                         (dumps_document(newdoc), _id))
            shown = newdoc if new else olddoc
            return {"value": apply_projection(shown, fields),
                    "lastErrorObject": {"n": 1, "updatedExisting": True}}

        result = self._write(state, run)
        return {"ok": 1.0, **result}

    def _cmd_drop(self, doc: dict) -> dict:
        db = doc.get("$db", "admin")
        coll = doc.get("drop")
        if not isinstance(coll, str) or not coll:
            raise MongoError(ERR_BAD_VALUE, "drop requires a collection name")
        state = self._state_for(db)
        if not self._collection_exists(state, coll):
            raise MongoError(ERR_NAMESPACE_NOT_FOUND,
                             f"ns not found: {db}.{coll}")
        table = _quote_coll(coll)

        def run(conn):
            conn.execute(f"DROP TABLE {table}")

        self._write(state, run)
        return {"ok": 1.0}

    def _cmd_dropdatabase(self, doc: dict) -> dict:
        """dropDatabase: mark the whole blobsql database deleted through
        the engine API (blocks queued for cleanup), same routing as every
        other command."""
        db = doc.get("$db", "admin")
        state = self._state_for(db)
        try:
            state.container.delete_database(state.db_name)
        except ManifestError:
            raise MongoError(ERR_NAMESPACE_NOT_FOUND,
                             f"database {db!r} does not exist") from None
        self._states.pop(db, None)
        return {"ok": 1.0, "dropped": db}

    def _hello_doc(self) -> dict:
        now = _dt.datetime.now(_dt.timezone.utc)
        return {
            "ok": 1.0,
            "isWritablePrimary": True,
            "ismaster": True,           # legacy alias
            "helloOk": True,
            "minWireVersion": MIN_WIRE_VERSION,
            "maxWireVersion": MAX_WIRE_VERSION,
            "maxBsonObjectSize": 16777216,
            "maxMessageSizeBytes": _MAX_MESSAGE_SIZE,
            "maxWriteBatchSize": 100000,
            "localTime": now,
            "connectionId": self.connection_id,
            # Deliberately omitted: logicalSessionTimeoutMinutes (no
            # sessions), setName/hosts (no replica set), msg (no
            # sharding), compression (no OP_COMPRESSED).
        }
