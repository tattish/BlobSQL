"""Tests for write-only multiversion storage semantics (both backends)."""

import pytest

from blobsql.backends import NotFound, PreconditionFailed
from conftest import ALL_BACKENDS, make_store


@pytest.fixture(params=ALL_BACKENDS)
def store(request, tmp_path, s3_server, az_server, gcs_server):
    return make_store(request.param, tmp_path, s3_server, az_server, gcs_server)


def test_write_only_versions(store):
    r1 = store.put("k", b"v1")
    r2 = store.put("k", b"v2")
    assert r1.version_id and r2.version_id
    assert r1.version_id != r2.version_id
    # current read sees the newest version
    assert store.get("k")[0] == b"v2"
    # old version still readable (write-only: never mutated in place)
    data, etag = store.get("k", version_id=r1.version_id)
    assert data == b"v1" and etag == r1.etag
    # head by version
    info = store.head("k", version_id=r1.version_id)
    assert info.size == 2 and info.version_id == r1.version_id


def test_delete_creates_marker_old_versions_survive(store):
    r1 = store.put("k", b"v1")
    r2 = store.put("k", b"v2")
    store.delete("k")
    with pytest.raises(NotFound):
        store.get("k")
    with pytest.raises(NotFound):
        store.head("k")
    # history intact
    assert store.get("k", version_id=r1.version_id)[0] == b"v1"
    assert store.get("k", version_id=r2.version_id)[0] == b"v2"


def test_versioned_delete_is_permanent(store):
    r1 = store.put("k", b"v1")
    store.put("k", b"v2")
    store.delete("k", version_id=r1.version_id)
    with pytest.raises(NotFound):
        store.get("k", version_id=r1.version_id)
    assert store.get("k")[0] == b"v2"


def test_list_versions(store):
    store.put("a", b"1")
    store.put("a", b"2")
    store.put("b", b"x")
    store.delete("b")
    versions = store.list_versions()
    a_versions = [v for v in versions if v.key == "a"]
    assert len(a_versions) == 2
    assert sum(1 for v in a_versions if v.is_latest) == 1
    b_versions = [v for v in versions if v.key == "b"]
    assert len(b_versions) == 2
    if store.__class__.__name__ in ("FileSystemBackend", "S3Backend"):
        # S3-style stores create an explicit delete marker as the newest version
        markers = [v for v in b_versions if v.is_delete_marker]
        assert len(markers) == 1 and markers[0].is_latest
    else:
        # Azure/GCS archive the current version: no delete markers exist
        assert all(not v.is_delete_marker for v in b_versions)
        assert sum(1 for v in b_versions if v.is_latest) == 0
    # live listing excludes deleted objects on every backend
    assert [o.key for o in store.list()] == ["a"]


def test_cas_still_works_with_versions(store):
    r1 = store.put("k", b"v1")
    r2 = store.put("k", b"v2", if_match=r1.etag)
    assert r2.etag
    with pytest.raises(PreconditionFailed):
        store.put("k", b"v3", if_match=r1.etag)
    store.put("k2", b"x", if_none_match=True)
    with pytest.raises(PreconditionFailed):
        store.put("k2", b"y", if_none_match=True)
