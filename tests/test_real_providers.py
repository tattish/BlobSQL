"""Opt-in tests against REAL object storage (AWS S3, Azure Blob, GCS).

Skipped unless the matching environment variable holds a full store URI
(same format as ``--store`` / ``BLOBSQL_STORE``)::

    BLOBSQL_TEST_S3_STORE=s3://bucket?endpoint=https%3A%2F%2Fs3.example&region=eu&access_key=AK&secret_key=SK
    BLOBSQL_TEST_AZ_STORE=az://container?account=acct&key=<base64>&endpoint=https%3A%2F%2F...
    BLOBSQL_TEST_GS_STORE=gs://bucket?access_key=GOOG...&secret_key=...

The default suite validates the wire-format backends against in-process dev
servers and published signing vectors only; these tests exist to validate
them against the real services. They run manually, or via the
``real-providers`` GitHub Actions workflow, which maps repository secrets
to these variables (see .github/workflows/real-providers.yml).

Safety: use DEDICATED test buckets/containers. A target whose manifest
holds any database not named ``realprovider-*`` is refused (skipped), so a
misconfigured production target is never written to. Each run uses a unique
database name and deletes it afterwards (best effort); orphan blocks from
interrupted runs are reclaimable with ``blobsql cleanup``.
"""

import os
import sqlite3
import uuid

import pytest

from blobsql.backends import PreconditionFailed, store_from_uri
from blobsql.engine import ManifestError, open_container
from blobsql.reader import Reader
from blobsql.writer import WriteSession

PROVIDERS = [
    ("s3", "BLOBSQL_TEST_S3_STORE"),
    ("az", "BLOBSQL_TEST_AZ_STORE"),
    ("gcs", "BLOBSQL_TEST_GS_STORE"),
]
ENV_OF = dict(PROVIDERS)
TEST_DB_PREFIX = "realprovider-"

pytestmark = pytest.mark.real_provider


def _open_test_container(uri, tmp_path):
    """Open the target and refuse it if it holds non-test data."""
    container = open_container(store_from_uri(uri),
                               cache_dir=str(tmp_path / "cache"))
    try:
        existing = container.list_databases()
    except ManifestError:
        existing = None  # no manifest yet: fresh target
    if existing is None:
        container.create()
    else:
        foreign = [d for d in existing if not d.startswith(TEST_DB_PREFIX)]
        if foreign:
            pytest.skip(
                f"refusing target that holds non-test databases {foreign}; "
                "use a dedicated test bucket/container")
    return container


@pytest.mark.parametrize("provider", [p for p, _var in PROVIDERS])
def test_real_provider_engine_roundtrip(provider, tmp_path):
    """Engine end-to-end against the real service: upload, read, Phase-1
    write, WAL write + apply, and create-if-absent precondition."""
    uri = os.environ.get(ENV_OF[provider])
    if not uri:
        pytest.skip(f"{provider}: set {ENV_OF[provider]} to run against "
                    "real storage")
    container = _open_test_container(uri, tmp_path)
    store = container.store
    db = f"{TEST_DB_PREFIX}{uuid.uuid4().hex[:12]}"
    probe = f"{TEST_DB_PREFIX}probe-{uuid.uuid4().hex[:8]}"
    try:
        # seed and upload a small database
        local = tmp_path / "seed.sqlite"
        conn = sqlite3.connect(local)
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        conn.execute("INSERT INTO t VALUES (1, 'one')")
        conn.commit()
        conn.close()
        container.upload_database(str(local), db)

        # read it back through the real service
        reader = Reader(container, db, str(tmp_path / "snaps"))
        conn = reader.connect()
        try:
            assert conn.execute("SELECT v FROM t WHERE id = 1").fetchone() \
                == ("one",)
        finally:
            conn.close()

        # Phase-1 write (lease + manifest CAS)
        with WriteSession(container, db, consistency="strong") as session:
            wconn = session.connect()
            wconn.execute("INSERT INTO t VALUES (2, 'two')")
            wconn.commit()
            wconn.close()
            session.commit()

        # WAL write, then fold it in with the serverless applier
        with WriteSession(container, db, wal=True, delta=True,
                          consistency="strong") as session:
            wconn = session.connect()
            wconn.execute("INSERT INTO t VALUES (3, 'three')")
            wconn.commit()
            wconn.close()
            session.commit()
        assert container.wal_pending(db), "WAL entry should be pending"
        container.apply_wal(db)
        assert not container.wal_pending(db)

        # a fresh reader (committed state only) sees all three rows
        reader = Reader(container, db, str(tmp_path / "snaps2"))
        conn = reader.connect(wal_tail=False)
        try:
            rows = conn.execute("SELECT id FROM t ORDER BY id").fetchall()
        finally:
            conn.close()
        assert rows == [(1,), (2,), (3,)]

        # create-if-absent is honored by the real service
        store.put(probe, b"x", if_none_match=True)
        with pytest.raises(PreconditionFailed):
            store.put(probe, b"y", if_none_match=True)
    finally:
        # best-effort cleanup of what this run created
        for key in (probe,):
            try:
                store.delete(key)
            except Exception:
                pass
        try:
            container.delete_database(db)
        except Exception:
            pass
