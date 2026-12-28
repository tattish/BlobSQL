"""WAL write mode through the PostgreSQL wire frontend (phase N2).

Covers: autocommit writes visible via WAL-tail folding before the applier
folds them, explicit transactions (COMMIT/ROLLBACK, and SQLSTATE 40001 when
a COMMIT races a concurrent writer), COPY, the extended protocol, batch
atomicity, the background applier thread, and concurrent writers through
one server with ground truth read back from the store.
"""

import threading
import time

import pytest

from blobsql.reader import Reader
from blobsql.serve import Backend, Server, WalApplier
from blobsql.serve.pgwire import PGHandler

from test_pgwire import (OID_FLOAT8, OID_INT8, OID_TEXT, PGClient, PgError,
                         _seed_container, decode_rows)


@pytest.fixture()
def wal_served(tmp_path):
    """A seeded container served over pgwire in WAL mode (trust auth).

    Yields (container, port, backend).
    """
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust", wal=True)
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    yield c, port, backend
    server.stop()


def _count(client, table="items"):
    _cols, rows, _tag = client.query(f"SELECT COUNT(*) FROM {table}")
    return int(rows[0][0])


def _committed_count(container, db_name, snap_dir):
    """Ground truth read from the store, committed state only (no tail)."""
    r = Reader(container, db_name, str(snap_dir))
    conn = r.connect(wal_tail=False)
    try:
        return conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]
    finally:
        conn.close()


def test_wal_autocommit_write_visible_before_apply(wal_served, tmp_path):
    """A wire write lands as a pending WAL entry; reads fold the tail, so
    the row is visible before the applier folds it into the manifest."""
    c, port, backend = wal_served
    client = PGClient(port)
    try:
        _c, _r, tag = client.query(
            "INSERT INTO items (id, name) VALUES (100, 'wal')")
        assert tag == "INSERT 0 1"
        # the write is a pending WAL entry, not yet in the manifest
        assert len(c.wal_pending("testdb")) == 1
        assert _committed_count(c, "testdb", tmp_path / "gt1") == 2
        # a fresh wire read folds the WAL tail: the row is visible now
        assert _count(client) == 3
        # the applier folds the entry in; the row stays visible
        stats = WalApplier(backend).tick()
        assert stats["applied"] == 1
        assert c.wal_pending("testdb") == []
        assert _committed_count(c, "testdb", tmp_path / "gt2") == 3
        assert _count(client) == 3
    finally:
        client.close()


def test_wal_explicit_tx_commit_and_rollback(wal_served):
    c, port, _backend = wal_served
    client = PGClient(port)
    other = PGClient(port)
    try:
        client.query("BEGIN")
        client.query("INSERT INTO items (id, name) VALUES (101, 'tx')")
        # uncommitted: invisible on a second connection
        assert _count(other) == 2
        client.query("COMMIT")
        # one WAL entry for the whole transaction; visible via tail fold
        assert len(c.wal_pending("testdb")) == 1
        assert _count(other) == 3
        client.query("BEGIN")
        client.query("INSERT INTO items (id, name) VALUES (102, 'rb')")
        client.query("ROLLBACK")
        assert _count(other) == 3
        assert len(c.wal_pending("testdb")) == 1
    finally:
        client.close()
        other.close()


def test_wal_explicit_tx_conflict_returns_40001(wal_served):
    """A COMMIT that races a concurrent writer fails with SQLSTATE 40001
    (serialization failure); the transaction is rolled back and the client
    retries the whole transaction, as in PostgreSQL."""
    c, port, backend = wal_served
    a = PGClient(port)
    b = PGClient(port)
    try:
        a.query("BEGIN")
        a.query("INSERT INTO items (id, name) VALUES (200, 'a')")
        # concurrent autocommit write lands between A's BEGIN and COMMIT
        b.query("INSERT INTO items (id, name) VALUES (201, 'b')")
        with pytest.raises(PgError) as err:
            a.query("COMMIT")
        assert err.value.code == "40001"
        # the failed transaction is rolled back; the connection is idle
        assert a.last_status == b"I"
        _c, _r, tag = a.query("ROLLBACK")  # no-op outside a transaction
        assert tag == "ROLLBACK"
        # ground truth after apply: only B's row landed
        WalApplier(backend).tick()
        assert c.wal_pending("testdb") == []
        columns, rows, _tag = a.query("SELECT id FROM items ORDER BY id")
        assert [r[0] for r in decode_rows(columns, rows)] == [1, 2, 201]
    finally:
        a.close()
        b.close()


def test_wal_copy(wal_served):
    c, port, _backend = wal_served
    client = PGClient(port)
    try:
        client.query("CREATE TABLE c (a INTEGER, b TEXT)")
        _cols, _rows, tag = client.copy_simple(
            "COPY c (a, b) FROM STDIN", b"1\tone\n2\ttwo\n")
        assert tag == "COPY 2"
        columns, rows, _tag = client.query("SELECT a, b FROM c ORDER BY a")
        assert decode_rows(columns, rows) == [[1, "one"], [2, "two"]]
        # CREATE TABLE + COPY = two WAL entries, both pending
        assert len(c.wal_pending("testdb")) == 2
    finally:
        client.close()


def test_wal_extended_protocol(wal_served):
    _c, port, _backend = wal_served
    client = PGClient(port)
    try:
        _c2, _r2, tag = client.execute_extended(
            "INSERT INTO items (id, name, price) VALUES ($1, $2, $3)",
            params=[3, "plum", 0.75],
            param_oids=[OID_INT8, OID_TEXT, OID_FLOAT8])
        assert tag == "INSERT 0 1"
        columns, rows, _tag = client.execute_extended(
            "SELECT id, name, price FROM items WHERE id = $1",
            params=[3], param_oids=[OID_INT8])
        assert decode_rows(columns, rows) == [[3, "plum", 0.75]]
    finally:
        client.close()


def test_wal_batch_atomicity(wal_served):
    """A multi-statement batch is one WAL entry: a failing statement
    rolls back the whole batch (no partial entry is appended)."""
    c, port, _backend = wal_served
    client = PGClient(port)
    try:
        with pytest.raises(PgError) as err:
            client.query("INSERT INTO items (id, name) VALUES (500, 'x'); "
                         "INSERT INTO nope VALUES (1);")
        assert err.value.code == "42P01"
        assert _count(client) == 2
        assert c.wal_pending("testdb") == []
    finally:
        client.close()


def test_wal_applier_thread_folds_pending(wal_served):
    """The background applier folds pending entries on its interval."""
    c, port, backend = wal_served
    applier = WalApplier(backend, interval=0.05)
    applier.start()
    client = PGClient(port)
    try:
        client.query("INSERT INTO items (id, name) VALUES (600, 'bg')")
        # the applier may fold the entry before we first look; either way
        # the WAL must drain within the deadline and the row stays visible
        deadline = time.monotonic() + 15
        while c.wal_pending("testdb") and time.monotonic() < deadline:
            time.sleep(0.05)
        assert c.wal_pending("testdb") == []
        assert _count(client) == 3
        assert c.poll().wal_seq >= 1  # the fold advanced the manifest
    finally:
        client.close()
        applier.stop()


def test_wal_concurrent_writers_no_lost_updates(tmp_path):
    """N concurrent wire writers (autocommit inserts, unique ids) through
    one WAL-mode server with the background applier running (the normal
    deployment): every row must land. Ground truth is read back from the
    store after the WAL drains."""
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust", wal=True,
                      wal_max_retries=50)
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    applier = WalApplier(backend, interval=0.2)
    applier.start()
    try:
        setup = PGClient(port)
        setup.query("CREATE TABLE counters (id INTEGER PRIMARY KEY, n INTEGER)")
        setup.close()
        n_threads, n_rows = 8, 10
        errors = []

        def worker(t):
            try:
                cl = PGClient(port)
                cl.sock.settimeout(120)  # contention can make writes slow
                try:
                    for i in range(n_rows):
                        cl.query("INSERT INTO counters (id, n) VALUES "
                                 f"({t * n_rows + i}, {i})")
                finally:
                    cl.close()
            except Exception as exc:  # noqa: BLE001 - collected, asserted
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(t,))
                   for t in range(n_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors, errors
        # let the applier drain whatever is still pending, then read ground
        # truth from the store (committed state only, no WAL tail)
        deadline = time.monotonic() + 60
        while c.wal_pending("testdb") and time.monotonic() < deadline:
            time.sleep(0.1)
        WalApplier(backend).tick()
        assert c.wal_pending("testdb") == []
        r = Reader(c, "testdb", str(tmp_path / "gt"))
        conn = r.connect(wal_tail=False)
        try:
            count, total = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(n), 0) FROM counters"
            ).fetchone()
        finally:
            conn.close()
        assert count == n_threads * n_rows
        assert total == n_threads * sum(range(n_rows))
    finally:
        applier.stop()
        server.stop()


# -- Full-sync mode (serve --wal-sync) ----------------------------------------


def test_wal_sync_backend_wiring(tmp_path):
    """wal_sync requires WAL mode and sets the connection default GUC to
    remote_apply (folded); without it the default is "on" (strong)."""
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust",
                      wal=True, wal_sync=True)
    assert backend.wal_sync is True
    with pytest.raises(ValueError):
        Backend(c, str(tmp_path / "snaps"), auth="trust",
                wal=False, wal_sync=True)


def test_wal_sync_autocommit_write_folded_before_ack(tmp_path):
    """In full-sync mode an autocommit write returns only after its entry
    is folded: no pending entry remains when the client gets its ack, and
    the committed state (no tail folding) already has the row."""
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust",
                      wal=True, wal_sync=True)
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    try:
        client = PGClient(port)
        try:
            _c, _r, tag = client.query(
                "INSERT INTO items (id, name) VALUES (100, 'sync')")
            assert tag == "INSERT 0 1"
            # acked => folded: nothing pending, committed state has the row
            assert c.wal_pending("testdb") == []
            assert _committed_count(c, "testdb", tmp_path / "gt") == 3
            assert _count(client) == 3
        finally:
            client.close()
    finally:
        server.stop()


def test_wal_applier_stats_include_skipped(tmp_path):
    """WalApplier.tick surfaces the tombstone count - the smoke signal for
    guard rejections - and honors the configured lease TTL."""
    from blobsql.wal import make_wal_entry, serialize_wal_entry, wal_key
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust", wal=True)
    m = c._fetch_manifest()
    tip = m.tip("testdb")
    # an entry the guard will reject (drifted base_version + bogus base pair)
    entry = make_wal_entry(10 ** 6, "wBad", tip.version + 5, 1, full=True,
                           blocks=[b"\x61" * 32], base_cutoff=m.wal_seq,
                           base_pending=[[10 ** 6 - 1, "wGhost"]])
    c.store.put(wal_key("testdb", 10 ** 6), serialize_wal_entry(entry))
    applier = WalApplier(backend, interval=60.0, lease_ttl=5.0)
    assert applier.lease_ttl == 5.0
    stats = applier.tick()
    assert stats["skipped"] == 1
    assert stats["applied"] == 0
    assert stats["errors"] == 0


# -- synchronous_commit GUC (per-request consistency through the wire) --------


def _guc_server(tmp_path, **backend_kwargs):
    c = _seed_container(tmp_path)
    backend = Backend(c, str(tmp_path / "snaps"), auth="trust", wal=True,
                      **backend_kwargs)
    server = Server(backend, PGHandler, "127.0.0.1", 0)
    port = server.start()
    return c, port, server


def test_guc_show_default_and_set_session(tmp_path):
    c, port, server = _guc_server(tmp_path)
    try:
        client = PGClient(port)
        try:
            _c, rows, _t = client.query("SHOW synchronous_commit")
            assert rows == [[b"on"]]
            client.query("SET synchronous_commit = off")
            _c, rows, _t = client.query("SHOW synchronous_commit")
            assert rows == [[b"off"]]
            client.query("SET synchronous_commit TO remote_apply")
            _c, rows, _t = client.query("SHOW synchronous_commit")
            assert rows == [[b"remote_apply"]]
            client.query("RESET synchronous_commit")
            _c, rows, _t = client.query("SHOW synchronous_commit")
            assert rows == [[b"on"]]
        finally:
            client.close()
    finally:
        server.stop()


def test_guc_invalid_value_and_unknown_parameter(tmp_path):
    c, port, server = _guc_server(tmp_path)
    try:
        client = PGClient(port)
        try:
            with pytest.raises(PgError) as e:
                client.query("SET synchronous_commit = bogus")
            assert e.value.code == "22023"
            with pytest.raises(PgError) as e:
                client.query("SET work_mem = 4MB")
            assert e.value.code == "22023"
            with pytest.raises(PgError) as e:
                client.query("SHOW work_mem")
            assert e.value.code == "22023"
        finally:
            client.close()
    finally:
        server.stop()


def test_guc_off_acks_before_fold(tmp_path):
    """synchronous_commit=off: the write acks with its entry still pending
    (async mode); the row is visible via WAL-tail folding."""
    c, port, server = _guc_server(tmp_path)
    try:
        client = PGClient(port)
        try:
            client.query("SET synchronous_commit = off")
            _c, _r, tag = client.query(
                "INSERT INTO items (id, name) VALUES (100, 'async')")
            assert tag == "INSERT 0 1"
            assert len(c.wal_pending("testdb")) == 1  # not folded at ack
            assert _count(client) == 3  # visible via tail folding
        finally:
            client.close()
    finally:
        server.stop()


def test_guc_remote_apply_acks_after_fold(tmp_path):
    """synchronous_commit=remote_apply: the write acks only after its entry
    is folded into the manifest (nothing pending at ack)."""
    c, port, server = _guc_server(tmp_path)
    try:
        client = PGClient(port)
        try:
            client.query("SET synchronous_commit = remote_apply")
            _c, _r, tag = client.query(
                "INSERT INTO items (id, name) VALUES (100, 'sync')")
            assert tag == "INSERT 0 1"
            assert c.wal_pending("testdb") == []  # folded at ack
            assert _committed_count(c, "testdb", tmp_path / "gt") == 3
        finally:
            client.close()
    finally:
        server.stop()


def test_guc_set_local_scoped_to_transaction(tmp_path):
    """SET LOCAL inside a transaction controls that COMMIT's consistency
    and reverts afterwards; bare SET inside a tx behaves like SET LOCAL."""
    c, port, server = _guc_server(tmp_path)
    try:
        client = PGClient(port)
        try:
            client.query("BEGIN")
            client.query("SET LOCAL synchronous_commit = remote_apply")
            _c, rows, _t = client.query("SHOW synchronous_commit")
            assert rows == [[b"remote_apply"]]
            client.query("INSERT INTO items (id, name) VALUES (100, 'tx')")
            client.query("COMMIT")
            # folded at ack, and the session default is untouched
            assert c.wal_pending("testdb") == []
            _c, rows, _t = client.query("SHOW synchronous_commit")
            assert rows == [[b"on"]]
            # bare SET inside a tx behaves like SET LOCAL
            client.query("BEGIN")
            client.query("SET synchronous_commit = off")
            client.query("INSERT INTO items (id, name) VALUES (101, 'tx2')")
            client.query("COMMIT")
            assert len(c.wal_pending("testdb")) == 1  # async ack
            _c, rows, _t = client.query("SHOW synchronous_commit")
            assert rows == [[b"on"]]
        finally:
            client.close()
    finally:
        server.stop()


def test_guc_default_derives_from_wal_sync_flag(tmp_path):
    """--wal-sync sets the connection default to remote_apply."""
    c, port, server = _guc_server(tmp_path, wal_sync=True)
    try:
        client = PGClient(port)
        try:
            _c, rows, _t = client.query("SHOW synchronous_commit")
            assert rows == [[b"remote_apply"]]
            _c, _r, tag = client.query(
                "INSERT INTO items (id, name) VALUES (100, 'def')")
            assert tag == "INSERT 0 1"
            assert c.wal_pending("testdb") == []  # folded by default
        finally:
            client.close()
    finally:
        server.stop()
