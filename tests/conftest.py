import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import pytest

from blobsql.backends import (
    AzureBackend,
    AzureConfig,
    FileSystemBackend,
    GCSBackend,
    GCSConfig,
    S3Backend,
    S3Config,
)
from blobsql.cache import BlockCache
from blobsql.devserver import (
    AZURITE_ACCOUNT,
    AZURITE_KEY,
    GCS_ACCESS_KEY,
    GCS_SECRET_KEY,
    DevAzureServer,
    DevGCSServer,
    DevS3Server,
)
from blobsql.engine import Container

ALL_BACKENDS = ["fs", "s3", "az", "gcs"]


@pytest.fixture()
def fs_container(tmp_path):
    store = FileSystemBackend(str(tmp_path / "store"))
    cache = BlockCache(str(tmp_path / "cache"))
    c = Container(store, cache=cache, name="test")
    c.create()
    return c


@pytest.fixture()
def s3_server(tmp_path):
    with DevS3Server(str(tmp_path / "s3root"), bucket="dev") as server:
        yield server


@pytest.fixture()
def s3_container(s3_server, tmp_path):
    cfg = S3Config(endpoint=s3_server.endpoint, bucket="dev",
                   access_key="test", secret_key="test", region="dev")
    store = S3Backend(cfg)
    cache = BlockCache(str(tmp_path / "cache"))
    c = Container(store, cache=cache, name="test")
    c.create()
    yield c
    store.close()


@pytest.fixture()
def az_server(tmp_path):
    with DevAzureServer(str(tmp_path / "azroot"), container="dev") as server:
        yield server


@pytest.fixture()
def az_container(az_server, tmp_path):
    cfg = AzureConfig(account=AZURITE_ACCOUNT, key=AZURITE_KEY,
                      container="dev", endpoint=az_server.endpoint,
                      path_style=True)
    store = AzureBackend(cfg)
    cache = BlockCache(str(tmp_path / "cache"))
    c = Container(store, cache=cache, name="test")
    c.create()
    yield c
    store.close()


@pytest.fixture()
def gcs_server(tmp_path):
    with DevGCSServer(str(tmp_path / "gcsroot"), bucket="dev") as server:
        yield server


@pytest.fixture()
def gcs_container(gcs_server, tmp_path):
    cfg = GCSConfig(bucket="dev", access_key=GCS_ACCESS_KEY,
                    secret_key=GCS_SECRET_KEY, endpoint=gcs_server.endpoint)
    store = GCSBackend(cfg)
    cache = BlockCache(str(tmp_path / "cache"))
    c = Container(store, cache=cache, name="test")
    c.create()
    yield c
    store.close()


def make_store(backend: str, tmp_path, s3_server, az_server, gcs_server):
    if backend == "fs":
        return FileSystemBackend(str(tmp_path / "store"))
    if backend == "s3":
        cfg = S3Config(endpoint=s3_server.endpoint, bucket="dev",
                       access_key="test", secret_key="test", region="dev")
        return S3Backend(cfg)
    if backend == "az":
        cfg = AzureConfig(account=AZURITE_ACCOUNT, key=AZURITE_KEY,
                          container="dev", endpoint=az_server.endpoint,
                          path_style=True)
        return AzureBackend(cfg)
    if backend == "gcs":
        cfg = GCSConfig(bucket="dev", access_key=GCS_ACCESS_KEY,
                        secret_key=GCS_SECRET_KEY, endpoint=gcs_server.endpoint)
        return GCSBackend(cfg)
    raise ValueError(backend)


@pytest.fixture(params=ALL_BACKENDS)
def container(request, tmp_path, s3_server, az_server, gcs_server):
    store = make_store(request.param, tmp_path, s3_server, az_server, gcs_server)
    cache = BlockCache(str(tmp_path / "cache"))
    c = Container(store, cache=cache, name="test")
    c.create()
    yield c
    store.close()
