import pytest

from blobsql.backends import (
    FileSystemBackend,
    NotFound,
    PreconditionFailed,
    S3Backend,
    S3Config,
)
from conftest import ALL_BACKENDS, make_store


@pytest.fixture(params=ALL_BACKENDS)
def store(request, tmp_path, s3_server, az_server, gcs_server):
    return make_store(request.param, tmp_path, s3_server, az_server, gcs_server)


def test_put_get_head(store):
    etag = store.put("a/b.txt", b"hello").etag
    data, etag2 = store.get("a/b.txt")
    assert data == b"hello"
    assert etag2 == etag
    info = store.head("a/b.txt")
    assert info.size == 5 and info.etag == etag


def test_get_missing(store):
    with pytest.raises(NotFound):
        store.get("nope")
    with pytest.raises(NotFound):
        store.head("nope")


def test_cas_if_match(store):
    etag = store.put("k", b"v1").etag
    store.put("k", b"v2", if_match=etag)
    assert store.get("k")[0] == b"v2"
    with pytest.raises(PreconditionFailed):
        store.put("k", b"v3", if_match=etag)  # stale etag
    assert store.get("k")[0] == b"v2"


def test_if_none_match(store):
    store.put("k", b"v1", if_none_match=True)
    with pytest.raises(PreconditionFailed):
        store.put("k", b"v2", if_none_match=True)
    assert store.get("k")[0] == b"v1"


def test_delete_conditional(store):
    etag = store.put("k", b"v1").etag
    store.delete("k", if_match=etag)
    with pytest.raises(NotFound):
        store.get("k")
    store.put("k2", b"v")
    with pytest.raises(PreconditionFailed):
        store.delete("k2", if_match="stale")


def test_list_prefix_and_pagination(store):
    for k in ["a/1", "a/2", "a/3", "b/1"]:
        store.put(k, b"x")
    all_objs = store.list()
    assert [o.key for o in all_objs] == ["a/1", "a/2", "a/3", "b/1"]
    assert [o.key for o in store.list("a/")] == ["a/1", "a/2", "a/3"]
    assert [o.key for o in store.list("zzz")] == []


def test_key_escape_rejected_fs(tmp_path):
    store = FileSystemBackend(str(tmp_path / "store"))
    with pytest.raises(Exception):
        store.put("../escape.txt", b"x")


def test_s3_list_pagination(s3_server, tmp_path):
    cfg = S3Config(endpoint=s3_server.endpoint, bucket="dev",
                   access_key="t", secret_key="t")
    store = S3Backend(cfg)
    for i in range(5):
        store.put(f"p/{i}", b"x")
    # dev server default page size is 1000; exercise token path directly
    items, token = s3_server.store.list("p/", 2, None)
    assert len(items) == 2 and token is not None
    items2, token2 = s3_server.store.list("p/", 2, token)
    assert len(items2) == 2 and token2 is not None
    items3, token3 = s3_server.store.list("p/", 2, token2)
    assert len(items3) == 1 and token3 is None
