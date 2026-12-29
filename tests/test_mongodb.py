"""MongoDB wire protocol frontend, phase 0 (handshake spike).

Covers the BSON codec (serve/bson.py) round-trips and loud refusals,
OP_QUERY legacy handshake + OP_MSG framing, and the phase-0 commands
(hello/isMaster, buildInfo, ping, endSessions) through a raw-socket
client helper - the same pattern as tests/test_pgwire.py. Real-pymongo
integration runs dev-only in WSL (the wire-version decision gate).
"""

import datetime as dt
import socket
import struct
import uuid

import pytest

from blobsql.serve import Backend, Server
from blobsql.serve.bson import (BsonError, ObjectId, Regex,
                                decode_document, encode_document)
from blobsql.serve.mongowire import (ERR_BAD_VALUE, ERR_COMMAND_NOT_FOUND,
                                     ERR_UNAUTHORIZED, MAX_WIRE_VERSION,
                                     MIN_WIRE_VERSION, OP_MSG, OP_QUERY,
                                     OP_REPLY, MongoHandler)

from test_pgwire import _seed_container

EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)


@pytest.fixture()
def mongo_served(tmp_path):
    """A seeded container served over the mongodb wire protocol."""
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust")
    server = Server(backend, MongoHandler, "127.0.0.1", 0)
    port = server.start()
    yield c, port
    server.stop()


@pytest.fixture()
def mongo_password_served(tmp_path):
    """A container served with non-trust auth (must refuse)."""
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="password",
                      default_password="secret")
    server = Server(backend, MongoHandler, "127.0.0.1", 0)
    port = server.start()
    yield c, port
    server.stop()


# -- raw-socket client helper ---------------------------------------------------

class MongoClient:
    """Minimal OP_QUERY/OP_MSG client for tests (mirrors PGClient)."""

    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port),
                                             timeout=10)
        self._request_id = 0

    def _next_id(self):
        self._request_id += 1
        return self._request_id

    def _send(self, op_code, body):
        rid = self._next_id()
        self.sock.sendall(struct.pack("<iiii", 16 + len(body), rid, 0,
                                      op_code) + body)
        return rid

    def _read_message(self):
        header = b""
        while len(header) < 16:
            chunk = self.sock.recv(16 - len(header))
            if not chunk:
                raise EOFError
            header += chunk
        length, rid, response_to, op_code = struct.unpack("<iiii", header)
        body = b""
        while len(body) < length - 16:
            chunk = self.sock.recv(length - 16 - len(body))
            if not chunk:
                raise EOFError
            body += chunk
        return rid, response_to, op_code, body

    def handshake(self, doc=None):
        """Legacy OP_QUERY isMaster on admin.$cmd; returns the reply doc."""
        doc = doc or {"isMaster": 1, "client": {"driver": {"name": "test"}}}
        body = (struct.pack("<i", 0) + b"admin.$cmd\x00"
                + struct.pack("<ii", 0, -1) + encode_document(doc))
        rid = self._send(OP_QUERY, body)
        _rid, response_to, op_code, reply = self._read_message()
        assert op_code == OP_REPLY, f"expected OP_REPLY, got {op_code}"
        assert response_to == rid
        _flags, _cursor, _from, nreturned = struct.unpack_from("<iqii",
                                                               reply, 0)
        assert nreturned == 1
        doc, _ = decode_document(reply[20:])
        return doc

    def command(self, doc, sequences=None, more_to_come=False):
        """OP_MSG command; returns the response doc (None if moreToCome)."""
        flag_bits = 2 if more_to_come else 0
        body = struct.pack("<i", flag_bits) + b"\x00" + encode_document(doc)
        for identifier, docs in (sequences or {}).items():
            payload = b"".join(encode_document(d) for d in docs)
            ident = identifier.encode() + b"\x00"
            size = 4 + len(ident) + len(payload)
            body += b"\x01" + struct.pack("<i", size) + ident + payload
        rid = self._send(OP_MSG, body)
        if more_to_come:
            return None
        _rid, response_to, op_code, reply = self._read_message()
        assert op_code == OP_MSG, f"expected OP_MSG, got {op_code}"
        assert response_to == rid
        (flags,) = struct.unpack_from("<i", reply, 0)
        assert flags == 0
        assert reply[4] == 0  # kind 0 section
        doc, _ = decode_document(reply[5:])
        return doc

    def send_raw(self, op_code, body):
        """Send a hand-built message; returns (op_code, body) of reply."""
        rid = self._send(op_code, body)
        _rid, response_to, op_code2, reply = self._read_message()
        assert response_to == rid
        return op_code2, reply

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


# -- unit: BSON codec ------------------------------------------------------------

def test_bson_roundtrip_all_phase1_types():
    oid = ObjectId.generate()
    doc = {
        "double": 3.25,
        "string": "hello \u00e9",
        "doc": {"a": 1, "b": [1, 2, {"c": None}]},
        "array": [1, "two", 3.0, None, True],
        "bin": b"\x00\x01\xff",
        "uuid": uuid.UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        "oid": oid,
        "bool_t": True,
        "bool_f": False,
        "dt": EPOCH + dt.timedelta(milliseconds=1700000000123),
        "null": None,
        "regex": Regex("^x.*", "im"),
        "int32": 42,
        "int32_min": -(2 ** 31),
        "int64": 2 ** 40,
        "int64_min": -(2 ** 63),
    }
    raw = encode_document(doc)
    back, consumed = decode_document(raw)
    assert consumed == len(raw)
    assert back == doc


def test_bson_key_order_preserved():
    doc = {"z": 1, "a": 2, "m": 3}
    back, _ = decode_document(encode_document(doc))
    assert list(back.keys()) == ["z", "a", "m"]


def test_bson_int32_int64_boundary():
    for value, type_byte in [(2 ** 31 - 1, 0x10), (2 ** 31, 0x12),
                             (-(2 ** 31), 0x10), (-(2 ** 31) - 1, 0x12)]:
        raw = encode_document({"v": value})
        assert raw[4] == type_byte, (value, raw[4])
        back, _ = decode_document(raw)
        assert back["v"] == value


def test_bson_bool_not_int():
    raw = encode_document({"v": True})
    assert raw[4] == 0x08
    raw = encode_document({"v": 1})
    assert raw[4] == 0x10


def test_bson_datetime_roundtrip():
    value = EPOCH + dt.timedelta(milliseconds=123456789)
    back, _ = decode_document(encode_document({"d": value}))
    assert back["d"] == value
    # naive datetimes are treated as UTC
    naive = dt.datetime(2024, 1, 2, 3, 4, 5)
    back, _ = decode_document(encode_document({"d": naive}))
    assert back["d"] == naive.replace(tzinfo=dt.timezone.utc)


def test_bson_objectid():
    a, b = ObjectId.generate(), ObjectId.generate()
    assert a != b
    assert ObjectId(a.raw) == a
    assert len(a.raw) == 12
    back, _ = decode_document(encode_document({"_id": a}))
    assert back["_id"] == a
    with pytest.raises(BsonError):
        ObjectId(b"short")


def test_bson_denied_types_raise():
    # hand-built documents with denied type bytes
    def doc_with(type_byte, payload=b""):
        body = bytes([type_byte]) + b"v\x00" + payload
        return struct.pack("<i", len(body) + 5) + body + b"\x00"

    for type_byte in (0x06, 0x0C, 0x0D, 0x0E, 0x0F, 0x11, 0x13, 0x7F, 0xFF):
        with pytest.raises(BsonError):
            decode_document(doc_with(type_byte))
    with pytest.raises(BsonError):
        decode_document(doc_with(0x99))  # unknown type byte


def test_bson_malformed_documents():
    with pytest.raises(BsonError):
        decode_document(b"\x05\x00")  # too short
    with pytest.raises(BsonError):
        decode_document(struct.pack("<i", 100) + b"\x00" * 5)  # bad length
    good = encode_document({"a": 1})
    with pytest.raises(BsonError):
        decode_document(good[:-1] + b"\x01")  # not null-terminated
    with pytest.raises(BsonError):
        decode_document(good[:6])  # truncated mid-element


def test_bson_unsupported_binary_subtype():
    body = bytes([0x05]) + b"v\x00" + struct.pack("<i", 3) + b"\x80abc"
    raw = struct.pack("<i", len(body) + 5) + body + b"\x00"
    with pytest.raises(BsonError):
        decode_document(raw)


def test_bson_cannot_encode_unknown_python_type():
    with pytest.raises(BsonError):
        encode_document({"v": object()})
    with pytest.raises(BsonError):
        encode_document({"v": 2 ** 70})


# -- wire: handshake ----------------------------------------------------------------

def test_op_query_legacy_handshake(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        doc = client.handshake()
        assert doc["ok"] == 1.0
        assert doc["isWritablePrimary"] is True
        assert doc["ismaster"] is True
        assert doc["helloOk"] is True
        assert doc["minWireVersion"] == MIN_WIRE_VERSION
        assert doc["maxWireVersion"] == MAX_WIRE_VERSION
        assert doc["maxBsonObjectSize"] == 16777216
        assert doc["maxMessageSizeBytes"] == 48000000
        assert doc["maxWriteBatchSize"] == 100000
        assert isinstance(doc["localTime"], dt.datetime)
        assert isinstance(doc["connectionId"], int)
        # never advertised: sessions, replica set, sharding, compression
        for absent in ("logicalSessionTimeoutMinutes", "setName", "hosts",
                       "msg", "compression"):
            assert absent not in doc, absent
    finally:
        client.close()


def test_op_msg_hello_and_ping(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        doc = client.command({"hello": 1, "$db": "admin"})
        assert doc["ok"] == 1.0
        assert doc["helloOk"] is True
        doc = client.command({"ping": 1, "$db": "admin"})
        assert doc == {"ok": 1.0}
        doc = client.command({"buildInfo": 1, "$db": "admin"})
        assert doc["ok"] == 1.0
        assert "version" in doc
        doc = client.command({"endSessions": [], "$db": "admin"})
        assert doc == {"ok": 1.0}
        # isMaster alias works over OP_MSG too
        doc = client.command({"isMaster": 1, "$db": "admin"})
        assert doc["ok"] == 1.0
    finally:
        client.close()


def test_unknown_command_clean_error(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        doc = client.command({"frobnicate": 1, "$db": "testdb"})
        assert doc["ok"] == 0.0
        assert doc["code"] == ERR_COMMAND_NOT_FOUND
        assert doc["codeName"] == "CommandNotFound"
        assert "frobnicate" in doc["errmsg"]
    finally:
        client.close()


def test_non_trust_backend_refused(mongo_password_served):
    _c, port = mongo_password_served
    client = MongoClient(port)
    try:
        doc = client.command({"ping": 1, "$db": "admin"})
        assert doc["ok"] == 0.0
        assert doc["code"] == ERR_UNAUTHORIZED
        assert doc["codeName"] == "Unauthorized"
    finally:
        client.close()


# -- wire: framing --------------------------------------------------------------------

def test_kind1_document_sequence_parsed(mongo_served):
    """A kind-1 section parses cleanly; an unknown command still answers
    CommandNotFound rather than a framing error."""
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        doc = client.command(
            {"frobnicate": 1, "$db": "testdb"},
            sequences={"documents": [{"_id": 1}, {"_id": 2}]})
        assert doc["code"] == ERR_COMMAND_NOT_FOUND
    finally:
        client.close()


def test_malformed_op_msg_gets_bad_value(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        # kind-0 section with truncated BSON
        body = struct.pack("<i", 0) + b"\x00" + b"\x0c\x00\x00\x00\x10"
        op_code, reply = client.send_raw(OP_MSG, body)
        assert op_code == OP_MSG
        assert reply[4] == 0
        doc, _ = decode_document(reply[5:])
        assert doc["ok"] == 0.0
        assert doc["code"] == ERR_BAD_VALUE
    finally:
        client.close()


def test_unknown_section_kind_gets_bad_value(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        body = struct.pack("<i", 0) + b"\x07" + b"whatever"
        op_code, reply = client.send_raw(OP_MSG, body)
        doc, _ = decode_document(reply[5:])
        assert doc["code"] == ERR_BAD_VALUE
    finally:
        client.close()


def test_more_to_come_sends_no_response(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        assert client.command({"ping": 1, "$db": "admin"},
                              more_to_come=True) is None
        # connection still usable: the next command gets its response
        doc = client.command({"ping": 1, "$db": "admin"})
        assert doc == {"ok": 1.0}
    finally:
        client.close()


def test_op_query_non_handshake_gets_command_not_found(mongo_served):
    _c, port = mongo_served
    client = MongoClient(port)
    try:
        body = (struct.pack("<i", 0) + b"admin.$cmd\x00"
                + struct.pack("<ii", 0, -1)
                + encode_document({"ping": 1}))
        op_code, reply = client.send_raw(OP_QUERY, body)
        assert op_code == OP_REPLY
        doc, _ = decode_document(reply[20:])
        assert doc["code"] == ERR_COMMAND_NOT_FOUND
    finally:
        client.close()

