"""Azure Shared Key signing and AzureBackend end-to-end tests.

The string-to-sign construction is checked against the structure documented in
"Authorize with Shared Key" (learn.microsoft.com). The dev server verifies the
client's signature with the well-known Azurite account key, so a wrong string
to sign fails end-to-end with 403 - the tests below would not pass otherwise.
"""

import pytest

from blobsql.backends import (
    AzureBackend,
    AzureConfig,
    NotFound,
    PreconditionFailed,
    StorageError,
    store_from_uri,
)
from blobsql.devserver import AZURITE_ACCOUNT, AZURITE_KEY, DevAzureServer


def _backend(endpoint: str) -> AzureBackend:
    cfg = AzureConfig(account=AZURITE_ACCOUNT, key=AZURITE_KEY,
                      container="dev", endpoint=endpoint, path_style=True)
    return AzureBackend(cfg)


def test_string_to_sign_structure():
    cfg = AzureConfig(account="contosorest", key="dGVzdA==", container="photos",
                      endpoint="https://contosorest.blob.core.windows.net")
    b = AzureBackend(cfg)
    sts = b._string_to_sign(
        "GET", "/photos",
        {"comp": ["list"]},
        {},
        0,
        now="Fri, 17 Nov 2017 01:07:37 GMT",
    )
    assert sts == (
        "GET\n\n\n\n\n\n\n\n\n\n\n\n"
        "x-ms-date:Fri, 17 Nov 2017 01:07:37 GMT\n"
        "x-ms-version:2020-12-06\n"
        "/contosorest/photos\n"
        "comp:list"
    )


def test_string_to_sign_put_with_body_and_conditionals():
    cfg = AzureConfig(account="acct", key="dGVzdA==", container="c",
                      endpoint="https://acct.blob.core.windows.net")
    b = AzureBackend(cfg)
    sts = b._string_to_sign(
        "PUT", "/c/blob",
        {},
        {"content-type": "application/octet-stream",
         "if-match": '"0x8CB1"',
         "x-ms-blob-type": "BlockBlob"},
        5,
        now="Fri, 17 Nov 2017 01:07:37 GMT",
    )
    lines = sts.split("\n")
    assert lines[0] == "PUT"
    assert lines[3] == "5"           # Content-Length field (non-zero)
    assert lines[5] == "application/octet-stream"
    assert lines[8] == '"0x8CB1"'    # If-Match
    assert lines[12].startswith("x-ms-blob-type:BlockBlob")
    assert lines[13].startswith("x-ms-date:")
    assert lines[14].startswith("x-ms-version:")
    assert lines[15] == "/acct/c/blob"


def test_string_to_sign_content_length_empty_when_zero():
    cfg = AzureConfig(account="acct", key="dGVzdA==", container="c",
                      endpoint="https://acct.blob.core.windows.net")
    b = AzureBackend(cfg)
    sts = b._string_to_sign("DELETE", "/c/blob", {}, {}, 0,
                            now="Fri, 17 Nov 2017 01:07:37 GMT")
    lines = sts.split("\n")
    assert lines[0] == "DELETE"
    assert lines[3] == ""  # Content-Length is empty, not "0"


def test_store_from_uri_az(tmp_path):
    uri = ("az://mycont?account=myaccount&key=" + AZURITE_KEY +
           "&endpoint=http%3A%2F%2F127.0.0.1%3A10000&path_style=true")
    store = store_from_uri(uri)
    assert isinstance(store, AzureBackend)
    assert store.cfg.account == "myaccount"
    assert store.cfg.container == "mycont"
    assert store.cfg.path_style is True
    assert store._endpoint == "http://127.0.0.1:10000"


def test_store_from_uri_az_default_endpoint():
    uri = "az://mycont?account=myaccount&key=" + AZURITE_KEY
    store = store_from_uri(uri)
    assert store._endpoint == "https://myaccount.blob.core.windows.net"
    assert store.cfg.path_style is False


def test_bad_credentials_rejected(tmp_path):
    with DevAzureServer(str(tmp_path / "azroot"), container="dev") as server:
        cfg = AzureConfig(account=AZURITE_ACCOUNT,
                          key="AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                          container="dev", endpoint=server.endpoint,
                          path_style=True)
        store = AzureBackend(cfg)
        with pytest.raises(StorageError) as exc_info:
            store.put("k", b"v")
        assert exc_info.value.status in (403, 401)


def test_end_to_end_all_operations(tmp_path):
    with DevAzureServer(str(tmp_path / "azroot"), container="dev") as server:
        store = _backend(server.endpoint)
        r1 = store.put("dir/blob.txt", b"hello")
        assert r1.etag and r1.version_id
        data, etag = store.get("dir/blob.txt")
        assert data == b"hello" and etag == r1.etag
        info = store.head("dir/blob.txt")
        assert info.size == 5 and info.etag == r1.etag
        assert info.version_id == r1.version_id

        # CAS via If-Match
        r2 = store.put("dir/blob.txt", b"world", if_match=r1.etag)
        assert store.get("dir/blob.txt")[0] == b"world"
        with pytest.raises(PreconditionFailed):
            store.put("dir/blob.txt", b"x", if_match=r1.etag)

        # create-if-absent via If-None-Match
        store.put("new", b"x", if_none_match=True)
        with pytest.raises(PreconditionFailed):
            store.put("new", b"y", if_none_match=True)

        # conditional delete
        store.delete("new", if_match=store.head("new").etag)
        with pytest.raises(NotFound):
            store.get("new")

        # versioned read of the archived original
        assert store.get("dir/blob.txt", version_id=r1.version_id)[0] == b"hello"

        # list with prefix
        store.put("other", b"o")
        keys = [o.key for o in store.list("dir/")]
        assert keys == ["dir/blob.txt"]

        # versioning enable + container create are idempotent
        store.enable_versioning()
        store.create_container()


def test_wrong_container_rejected(tmp_path):
    with DevAzureServer(str(tmp_path / "azroot"), container="dev") as server:
        cfg = AzureConfig(account=AZURITE_ACCOUNT, key=AZURITE_KEY,
                          container="other", endpoint=server.endpoint,
                          path_style=True)
        store = AzureBackend(cfg)
        with pytest.raises(NotFound):
            store.put("k", b"v")
