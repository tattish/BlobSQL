# Instances and branching on blobsql

How to build hosted, branchable database offerings on blobsql: each
**instance** is its own container, each **branch** is a database within
the instance's container. Everything lives in the object store — an
instance or branch is just manifest entries plus immutable, content-
addressed blocks, so the control plane that creates them can be
ephemeral too.

## The model

- **Instance = own container** (own store URI / bucket + manifest).
  Strong isolation: its own manifest version chain, its own block
  namespace, its own timepoints. Creating an instance is `create()` on a
  fresh store — one conditional PUT.
- **Branch = database within the instance's container**, forked with
  `Container.copy_database(src, dst)`. Verified to share all blocks with
  **no data movement** — an instant copy-on-write fork with its own chain
  version, WAL, and lease. Writes to a branch never touch the source.
- **Branches are forked individually.** There is no cross-instance
  branching: blocks are container-scoped, so copying across instances is
  a full copy (upload/download), not a fork.
- **Versioning and timepoints** come as designed: per-database chain
  versions (`history`, `query --at-version`), container manifest versions
  (`poll_at`, `query --at-manifest`), delta chains with serverless
  `compact`. Timepoint reads never mutate anything.

## Lifecycle (Python API)

```python
from blobsql.backends import store_from_uri
from blobsql.engine import open_container

inst = open_container(store_from_uri("s3://bucket-inst-a?..."),
                     cache_dir="/cache/inst-a")
inst.create()                              # create the instance
inst.upload_database("seed.sqlite", "main") # seed the main database
inst.copy_database("main", "branch1")       # instant CoW branch
# ... writes through a branch session do not affect main ...
inst.delete_database("branch1")             # queues blocks for cleanup
inst.cleanup()                              # reclaim unreferenced blocks
```

CLI equivalents: `blobsql --store <uri> create | upload | copy | delete |
list | history | query --at-version | query --at-manifest | compact`.

## Wire access (PostgreSQL protocol)

`blobsql serve` in instance mode routes the startup database name:

- `instance` → the container's `main` database (`--default-db` to change)
- `instance/branch` → the `branch` database

`pg_database` lists the instance's branches as wire names, and user
config entries can carry a `databases` list to grant CONNECT per branch
(denial `42501`). See [pgwire-interface.md](pgwire-interface.md) for the
full interface design and `docs/implementation-plan.md` for planned
phases.

## Semantics and limits

- **Writes** serialize per database on a store-side lease: competitors
  wait (poll 0.5 s, up to `lease_wait`, default 60 s) then fail cleanly
  with `55P03` — verified through the wire within one server process and
  across two server processes on the same store, no lost updates.
  WAL-mode appends (`wal=True`) plus the serverless applier are available
  at the API level for append-style workloads.
- **Durability** is entirely the object store's: manifest CAS commits,
  immutable blocks, leases with expiry/takeover detection. Any process
  can be killed at any moment.
- **`fs://` caveat:** the local-directory emulator's concurrency
  semantics differ from real object stores (the "current version"
  pointer can tear under concurrent readers) — see
  [fs-backend-concurrency.md](fs-backend-concurrency.md) before
  interpreting `fs://` concurrency test results.
