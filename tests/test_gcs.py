"""GCS GOOG4-HMAC-SHA256 signing and GCSBackend end-to-end tests.

The dev server verifies the client's GOOG4-HMAC-SHA256 signature with a fixed
test HMAC key, so a wrong canonical request fails end-to-end with 403.

GCS-specific semantics under test:
* the generation number is reported as both etag and version_id,
* x-goog-if-generation-match: 0 implements create-if-absent,
* x-goog-if-generation-match: <gen> implements CAS,
* ?generation= reads/deletes a specific (noncurrent) version,
* version-less DELETE archives the live generation (no delete markers).
"""

import pytest

from blobsql.backends import (
    GCSBackend,
    GCSConfig,
    NotFound,
    PreconditionFailed,
    StorageError,
    store_from_uri,
)
from blobsql.devserver import GCS_ACCESS_KEY, GCS_SECRET_KEY, DevGCSServer


def _backend(endpoint: str) -> GCSBackend:
    cfg = GCSConfig(bucket="dev", access_key=GCS_ACCESS_KEY,
                    secret_key=GCS_SECRET_KEY, endpoint=endpoint)
    return GCSBackend(cfg)


def test_authorization_header_shape():
    cfg = GCSConfig(bucket="bkt", access_key="GOOGABC",
                    secret_key="secret", endpoint="https://storage.googleapis.com")
    b = GCSBackend(cfg)
    headers = b._sign("GET", "/bkt/obj", {}, {}, b"",
                      now=("20240101T000000Z", "20240101"))
    auth = headers["authorization"]
    assert auth.startswith("GOOG4-HMAC-SHA256 ")
    assert "Credential=GOOGABC/20240101/auto/storage/goog4_request" in auth
    assert "SignedHeaders=host;x-goog-content-sha256;x-goog-date" in auth
    sig = auth.rsplit("Signature=", 1)[1]
    assert len(sig) == 64 and all(c in "0123456789abcdef" for c in sig)


def test_store_from_uri_gs():
    uri = ("gs://mybucket?access_key=GOOG123&secret_key=sekret"
           "&endpoint=http%3A%2F%2F127.0.0.1%3A9000")
    store = store_from_uri(uri)
    assert isinstance(store, GCSBackend)
    assert store.cfg.bucket == "mybucket"
    assert store.cfg.access_key == "GOOG123"
    assert store.cfg.secret_key == "sekret"
    assert store._endpoint == "http://127.0.0.1:9000"


def test_store_from_uri_gs_defaults():
    store = store_from_uri("gs://mybucket?access_key=GOOG123&secret_key=sekret")
    assert store._endpoint == "https://storage.googleapis.com"
    assert store.cfg.location == "auto"


def test_bad_credentials_rejected(tmp_path):
    with DevGCSServer(str(tmp_path / "gcsroot"), bucket="dev") as server:
        cfg = GCSConfig(bucket="dev", access_key=GCS_ACCESS_KEY,
                        secret_key="wrong-secret", endpoint=server.endpoint)
        store = GCSBackend(cfg)
        with pytest.raises(StorageError) as exc_info:
            store.put("k", b"v")
        assert exc_info.value.status in (403, 401)


def test_generation_is_etag_and_version_id(tmp_path):
    with DevGCSServer(str(tmp_path / "gcsroot"), bucket="dev") as server:
        store = _backend(server.endpoint)
        r1 = store.put("k", b"v1")
        r2 = store.put("k", b"v2")
        assert r1.etag == r1.version_id
        assert r2.etag == r2.version_id
        assert r1.version_id != r2.version_id
        assert int(r2.version_id) > int(r1.version_id)
        # head reports the generation too
        info = store.head("k")
        assert info.etag == r2.version_id == info.version_id
        # old generation readable, etag matches the generation
        data, etag = store.get("k", version_id=r1.version_id)
        assert data == b"v1" and etag == r1.version_id


def test_generation_cas_and_create(tmp_path):
    with DevGCSServer(str(tmp_path / "gcsroot"), bucket="dev") as server:
        store = _backend(server.endpoint)
        r1 = store.put("k", b"v1")
        # CAS: write only if the current generation matches
        store.put("k", b"v2", if_match=r1.version_id)
        assert store.get("k")[0] == b"v2"
        with pytest.raises(PreconditionFailed):
            store.put("k", b"v3", if_match=r1.version_id)  # stale generation
        # create-if-absent: only succeeds when no live version exists
        store.put("new", b"x", if_none_match=True)
        with pytest.raises(PreconditionFailed):
            store.put("new", b"y", if_none_match=True)
        # CAS delete
        etag = store.head("new").etag
        store.delete("new", if_match=etag)
        with pytest.raises(NotFound):
            store.get("new")


def test_archive_delete_and_versioned_delete(tmp_path):
    with DevGCSServer(str(tmp_path / "gcsroot"), bucket="dev") as server:
        store = _backend(server.endpoint)
        r1 = store.put("k", b"v1")
        r2 = store.put("k", b"v2")
        # version-less delete archives the live generation
        store.delete("k")
        with pytest.raises(NotFound):
            store.get("k")
        with pytest.raises(NotFound):
            store.head("k")
        # archived generations survive
        assert store.get("k", version_id=r1.version_id)[0] == b"v1"
        assert store.get("k", version_id=r2.version_id)[0] == b"v2"
        # versioned delete is permanent
        store.delete("k", version_id=r1.version_id)
        with pytest.raises(NotFound):
            store.get("k", version_id=r1.version_id)
        assert store.get("k", version_id=r2.version_id)[0] == b"v2"
        # deleting a missing generation -> NotFound
        with pytest.raises(NotFound):
            store.delete("k", version_id="999")


def test_list_and_list_versions(tmp_path):
    with DevGCSServer(str(tmp_path / "gcsroot"), bucket="dev") as server:
        store = _backend(server.endpoint)
        store.put("a/1", b"1")
        store.put("a/2", b"2")
        store.put("a/1", b"1b")
        store.put("b", b"x")
        store.delete("b")
        assert [o.key for o in store.list()] == ["a/1", "a/2"]
        assert [o.key for o in store.list("a/")] == ["a/1", "a/2"]
        versions = store.list_versions()
        a_versions = [v for v in versions if v.key == "a/1"]
        assert len(a_versions) == 2
        assert sum(1 for v in a_versions if v.is_latest) == 1
        # no delete markers on GCS; archived version is simply not latest
        assert all(not v.is_delete_marker for v in versions)
        b_versions = [v for v in versions if v.key == "b"]
        # the live data version plus the archive record, neither latest
        assert len(b_versions) == 2
        assert all(not v.is_latest for v in b_versions)


def test_versioning_and_bucket_create(tmp_path):
    with DevGCSServer(str(tmp_path / "gcsroot"), bucket="dev") as server:
        store = _backend(server.endpoint)
        store.enable_versioning()
        store.create_container()
        store.put("k", b"v")
        assert store.get("k")[0] == b"v"


def test_wrong_bucket_rejected(tmp_path):
    with DevGCSServer(str(tmp_path / "gcsroot"), bucket="dev") as server:
        cfg = GCSConfig(bucket="other", access_key=GCS_ACCESS_KEY,
                        secret_key=GCS_SECRET_KEY, endpoint=server.endpoint)
        store = GCSBackend(cfg)
        with pytest.raises(NotFound):
            store.put("k", b"v")
