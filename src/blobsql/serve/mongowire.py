"""MongoDB wire protocol frontend (phases 0-1: handshake + CRUD).

Speaks OP_MSG (2013) plus the legacy OP_QUERY (2004) initial handshake
that current drivers still use for the first `hello`/`isMaster` on
`admin.$cmd`. Phase 0 commands: hello (isMaster alias), buildInfo,
ping, endSessions. Phase 1 commands: insert, find, update, delete,
getMore, killCursors, listDatabases, listCollections. Everything else
answers CommandNotFound (59) cleanly. Trust auth only for now
(decision: functionality first); non-trust backends are refused with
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
import socket
import sqlite3
import struct
import threading

from ..reader import Reader
from ..writer import WriteSession
from . import Backend, ConnectionState, UnknownDatabase
from .bson import (BsonError, ObjectId, decode_document, encode_document)
from .mql import (MqlError, apply_projection, dumps_document,
                  id_column_value, loads_document, replacement_document,
                  translate_filter, translate_sort, translate_update)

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
ERR_COMMAND_NOT_FOUND = 59
ERR_CURSOR_NOT_FOUND = 43
ERR_DUPLICATE_KEY = 11000

_ERROR_NAMES = {
    ERR_INTERNAL: "InternalError",
    ERR_BAD_VALUE: "BadValue",
    ERR_UNAUTHORIZED: "Unauthorized",
    ERR_NAMESPACE_NOT_FOUND: "NamespaceNotFound",
    ERR_COMMAND_NOT_FOUND: "CommandNotFound",
    ERR_CURSOR_NOT_FOUND: "CursorNotFound",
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
        return reader.connect()

    def _write(self, state: ConnectionState, run):
        """Run run(conn) in one autocommit write session: lease held, one
        manifest CAS per commit (or one WAL entry in WAL mode) - the same
        batching COPY uses. run must be re-runnable (WAL retries)."""
        if self.backend.wal:
            return self.backend._wal_write(state, run)
        with WriteSession(state.container, state.db_name,
                          owner=state.user or None,
                          consistency=self.backend._consistency_for(state),
                          lease_wait=self.backend.lease_wait) as session:
            conn = session.connect()
            try:
                result = run(conn)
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
            try:
                entry["conn"].close()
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
        if not updates or not self._collection_exists(state, coll):
            return {"ok": 1.0, "n": 0, "nModified": 0}
        table = _quote_coll(coll)
        counts = [0, 0]

        def run(conn):
            for u in updates:
                if not isinstance(u, dict):
                    raise MongoError(ERR_BAD_VALUE,
                                     "update entries must be objects")
                if u.get("upsert"):
                    raise MongoError(ERR_BAD_VALUE,
                                     "upsert is not implemented yet (phase 2)")
                if u.get("multi"):
                    raise MongoError(ERR_BAD_VALUE,
                                     "multi update is not implemented yet "
                                     "(phase 2)")
                where, params = translate_filter(u.get("q"))
                uu = u.get("u")
                translated = translate_update(uu)
                target = (f"_id IN (SELECT _id FROM {table} "
                          f"WHERE {where} LIMIT 1)")
                if translated is None:
                    sql = (f"UPDATE {table} SET doc = json_set(?, '$._id', "
                           f"json(json_extract(doc, '$._id'))) "
                           f"WHERE {target}")
                    cur = conn.execute(sql, [replacement_document(uu)]
                                       + params)
                else:
                    expr, eparams = translated
                    sql = f"UPDATE {table} SET doc = {expr} WHERE {target}"
                    cur = conn.execute(sql, eparams + params)
                counts[0] += max(cur.rowcount, 0)
                counts[1] += max(cur.rowcount, 0)
            return counts[0]

        self._write(state, run)
        # n == nModified: SQLite rowcount cannot distinguish matched from
        # modified (documented gap).
        return {"ok": 1.0, "n": counts[0], "nModified": counts[1]}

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
