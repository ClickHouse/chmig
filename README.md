# chmig: Heroku Postgres → ClickHouse managed Postgres

chmig is a minimal-downtime migration tool for Heroku Postgres. Heroku's
classic tiers expose neither WAL nor logical replication, so chmig captures
changes with **triggers**, copies the data from a consistent snapshot, and
keeps the target in sync until a short, write-frozen cutover. The approach is
modeled on an earlier trigger-based Heroku migrator
but rebuilt around lighter statement-level capture. See [DESIGN.md](DESIGN.md)
for how it differs, the overhead benchmarks, and the alternatives (Heroku
Postgres Advanced supports native logical replication; use that when you can).

## Install

```bash
pip install .            # Python 3.10+, needs pg_dump/psql >= the Heroku server version
# or
docker build -t chmig . && docker run --rm -e HEROKU_URL -e TARGET_URL chmig preflight
```

Run it on a long-lived host close to both databases, such as an EC2 instance
in the same AWS region. A Heroku dyno isn't needed. The copy is resumable per
table, so a restart only redoes tables that hadn't finished.

```bash
export HEROKU_URL="$(heroku config:get DATABASE_URL -a your-app)"   # primary, not a follower
export TARGET_URL="postgresql://postgres:...@<host>:5432/postgres?sslmode=require"  # direct port, not PgBouncer
```

## Runbook

```bash
chmig preflight             # read-only; FAIL items must be fixed first
chmig setup                 # schema copy, defer secondary indexes, install capture triggers
chmig copy --workers 4      # snapshot copy (parallel, resumable), then parallel index rebuild
chmig sync                  # leave running; applies queued changes continuously
chmig status                # phase, copy progress, queue depth / size
chmig verify --checksum     # any time; read-only

# Cutover (put the app in maintenance mode first)
chmig cutover --role <heroku_app_role> [--role <other credential> ...] --checksum
#   REVOKE writes per table -> wait for older transactions -> final drain
#   -> sync sequences -> verify. Then repoint DATABASE_URL at the target.
chmig revert                # if needed: restores the exact original write grants on Heroku
chmig cleanup --target-too  # drop triggers + _chmig from Heroku, and bookkeeping from target
```

**During the migration, don't run DDL on Heroku.** That means no migrations,
no new tables and no new indexes. Tables created after `setup` are reported
and *not* replicated.

| Option | Default | Notes |
|---|---|---|
| `--schema` | all app schemas | repeatable |
| `--exclude-table schema.table` | none | repeatable |
| `copy --workers` | 4 | parallel table streams sharing one snapshot |
| `copy --index-workers / --maintenance-work-mem` | 4 / 1GB | deferred index rebuild |
| `setup --no-defer-indexes` | off | keep indexes during the copy (slower copy) |
| `setup --lock-timeout` | 3s | per-table trigger install, retried with backoff |
| `sync --batch` | 20000 | max keys per table per round |

## What gets created on Heroku

* The schema `_chmig`, holding one key-only delta table per migrated table,
  the trigger functions, and `truncates`/`revoked`/`tables` bookkeeping.
* The triggers `chmig_ins`, `chmig_upd`, `chmig_updkey`, `chmig_del` and
  `chmig_trunc` (or `chmig_row` on partitioned parents) on each migrated table.

`chmig cleanup` removes all of it. To do it by hand: `DROP SCHEMA _chmig CASCADE;`
and then check that `SELECT count(*) FROM pg_trigger WHERE tgname LIKE 'chmig_%'`
returns 0.

## Tests

```bash
tests/run-local-pg.sh     # starts throwaway source/target servers on :5433/:5434
pip install -e '.[test]' && pytest -q
PYTHONPATH=. python bench/trigger_overhead.py postgresql://postgres@localhost:5433/postgres
```

The end-to-end test runs setup, copy and sync while a writer thread runs
single-row and bulk DML, primary-key changes, cross-partition moves, writes
straight into a leaf partition, a unique-value swap, FK cascades and
TRUNCATEs, and writes through a second app credential. It then cuts over,
checksum-verifies every table, checks that both credentials are frozen,
reverts and cleans up.
