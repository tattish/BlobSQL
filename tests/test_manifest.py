import pytest

from blobsql.manifest import (
    Manifest,
    ManifestError,
    blockid_to_hex,
    hex_to_blockid,
    resolve_blocks,
)


def test_roundtrip_empty():
    m = Manifest(blocksize=4096, namesize=32)
    m2 = Manifest.parse(m.compose())
    assert m2.blocksize == 4096
    assert m2.namesize == 32
    assert m2.databases == []
    assert m2.delete_list == []


def test_roundtrip_databases_and_blocks():
    m = Manifest(blocksize=4096, namesize=32)
    b1 = [bytes([i]) * 32 for i in range(5)]
    b2 = [bytes([9]) * 32 for _ in range(3)]
    m.add_database("alpha.db", b1)
    m.add_database("beta.db", b2)
    m.add_to_delete_list([b"\x01" * 32], 12345)
    m2 = Manifest.parse(m.compose(), etag='"abc"')
    assert m2.etag == '"abc"'
    assert [d.name for d in m2.databases] == ["alpha.db", "beta.db"]
    alpha = m2.find("alpha.db")
    assert alpha.blocks == b1
    assert m2.find("beta.db").blocks == b2
    assert m2.delete_list[0].blockid == b"\x01" * 32
    assert m2.delete_list[0].timestamp == 12345
    assert m2.max_dbid == 2


def test_version_mismatch():
    m = Manifest()
    data = bytearray(m.compose())
    data[3] = 99
    with pytest.raises(ManifestError):
        Manifest.parse(bytes(data))


def test_block_sharing_copy_roundtrip():
    m = Manifest(blocksize=4096, namesize=32)
    blocks = [bytes([i]) * 32 for i in range(4)]
    m.add_database("orig.db", blocks)
    m.copy_database("orig.db", "copy.db")
    m2 = Manifest.parse(m.compose())
    copy = m2.find("copy.db")
    assert copy.parentid == m2.find("orig.db").dbid
    assert copy.overrides == {}  # identical: nothing stored
    assert resolve_blocks(m2, copy) == blocks


def test_parent_delta_roundtrip():
    m = Manifest(blocksize=4096, namesize=32)
    blocks = [bytes([i]) * 32 for i in range(4)]
    m.add_database("orig.db", blocks)
    child = m.copy_database("orig.db", "child.db")
    # modify two blocks of the child
    newblocks = list(blocks)
    newblocks[1] = b"\xaa" * 32
    newblocks[3] = b"\xbb" * 32
    m.replace_blocks(child, newblocks)
    m2 = Manifest.parse(m.compose())
    child2 = m2.find("child.db")
    assert set(child2.overrides) == {1, 3}
    assert resolve_blocks(m2, child2) == newblocks
    # original untouched
    assert resolve_blocks(m2, m2.find("orig.db")) == blocks


def test_deleted_db_roundtrip():
    m = Manifest(blocksize=4096, namesize=32)
    m.add_database("gone.db", [b"\x00" * 32])
    m.remove_database("gone.db")
    m2 = Manifest.parse(m.compose())
    assert m2.find("gone.db") is None
    db = [d for d in m2.databases if d.name == "gone.db"][0]
    assert db.deleted
    assert m2.live_databases() == []


def test_name_truncation_to_127_bytes():
    m = Manifest()
    long_name = "x" * 200 + ".db"
    m.add_database(long_name, [])
    m2 = Manifest.parse(m.compose())
    assert m2.databases[0].name == long_name[:127]


def test_blockid_hex_helpers():
    bid = bytes(range(32))
    name = blockid_to_hex(bid)
    assert name == bid.hex().upper() + ".bcv"
    assert hex_to_blockid(name, 32) == bid
    assert hex_to_blockid("manifest.bcv", 32) is None
    assert hex_to_blockid("zz.bcv", 32) is None
    assert hex_to_blockid(bid.hex() + ".bcv", 16) is None  # wrong size


def test_domains_roundtrip():
    """Per-block storage domains survive a compose/parse round trip (they
    live in a trailing extension section after the CBS block lists)."""
    m = Manifest(blocksize=4096, namesize=32)
    blocks = [bytes([i]) * 32 for i in range(4)]
    db = m.add_database("app.db", blocks)
    db.domains = ["default", "cold", "default", "cold"]
    # a delta layer keeps its own domains list
    layer = m.add_delta("app.db", parentid=db.dbid, nblocks=4,
                        overrides={1: b"\xee" * 32}, version=2)
    layer.domains = ["default", "cold", "cold", "cold"]
    m2 = Manifest.parse(m.compose())
    base2 = [d for d in m2.databases if d.parentid == 0][0]
    layer2 = [d for d in m2.databases if d.parentid != 0][0]
    assert base2.domains == ["default", "cold", "default", "cold"]
    assert layer2.domains == ["default", "cold", "cold", "cold"]


def test_domains_roundtrip_with_routing_marker():
    """The domains section follows the routing marker; both must parse."""
    m = Manifest(blocksize=4096, namesize=32)
    db = m.add_database("app.db", [b"\x00" * 32, b"\x11" * 32])
    db.domains = ["default", "cold"]
    m.routing_version_id = "a" * 64
    m2 = Manifest.parse(m.compose())
    assert m2.routing_version_id == "a" * 64
    assert m2.find("app.db").domains == ["default", "cold"]


def test_no_domains_section_when_unset():
    """Single-domain containers write no domains section (CBS-pure manifest
    apart from the optional routing marker)."""
    m = Manifest(blocksize=4096, namesize=32)
    m.add_database("app.db", [b"\x00" * 32])
    data = m.compose()
    assert b"\x00SQCD" not in data
    m2 = Manifest.parse(data)
    assert m2.find("app.db").domains == []
