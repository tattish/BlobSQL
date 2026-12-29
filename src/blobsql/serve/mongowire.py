"""MongoDB wire protocol frontend (phase 0: handshake spike).

Speaks OP_MSG (2013) plus the legacy OP_QUERY (2004) initial handshake
that current drivers still use for the first `hello`/`isMaster` on
`admin.$cmd`. Phase 0 commands: hello (isMaster alias), buildInfo,
ping, endSessions. Everything else answers CommandNotFound (59)
cleanly. Trust auth only for now (decision: functionality first);
non-trust backends are refused with Unauthorized (13).

The hello response deliberately omits logicalSessionTimeoutMinutes
(no driver sessions), setName/hosts (no replica set), msg (no
sharding) and compression (no OP_COMPRESSED), so drivers treat the
server as a plain standalone. Wire versions are module constants -
the phase-0 spike against real pymongo settles the workable range
(decision gate in docs/mongodb-wire.md).

Storage routing (phase 1+): the `$db` field of each command maps to
Backend.resolve($db) - the same routing pgwire uses; a collection is
the SQLite table `(_id BLOB PRIMARY KEY, doc TEXT)` in that database
(shared namespace decision: one store, three dialects).
"""

from __future__ import annotations

import datetime as _dt
import socket
import struct
import threading

from . import Backend
from .bson import (BsonError, decode_document, encode_document)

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
ERR_DUPLICATE_KEY = 11000

_ERROR_NAMES = {
    ERR_INTERNAL: "InternalError",
    ERR_BAD_VALUE: "BadValue",
    ERR_UNAUTHORIZED: "Unauthorized",
    ERR_NAMESPACE_NOT_FOUND: "NamespaceNotFound",
    ERR_COMMAND_NOT_FOUND: "CommandNotFound",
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


class MongoHandler:
    """MongoDB wire protocol connection handler (phase 0).

    Instantiated per connection as ``MongoHandler(sock, backend)``;
    ``run()`` serves until the client disconnects.
    """

    def __init__(self, sock: socket.socket, backend: Backend):
        self.sock = sock
        self.backend = backend
        self.connection_id = _next_connection_id()
        self._request_id = 0
        self._resolved = None  # phase 1: resolved database per $db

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
        return _error_doc(ERR_COMMAND_NOT_FOUND, f"no such command: {cmd}")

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
